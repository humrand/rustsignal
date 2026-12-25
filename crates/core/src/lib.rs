//! Backend de Rustsignal: Signal (vía presage/libsignal) en un hilo propio.
//!
//! Los futuros de presage no son `Send`, así que todo corre en un runtime
//! `current_thread` + `LocalSet` dentro de un hilo del sistema. La UI solo
//! habla con él por canales y nunca se bloquea.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    path::PathBuf,
    thread,
    time::{Instant, UNIX_EPOCH},
};

use anyhow::Context;
use directories::ProjectDirs;
use futures::{channel::oneshot, future, pin_mut, StreamExt};
use presage::{
    libsignal_service::{
        configuration::SignalServers,
        profile_name::ProfileName,
        sender::AttachmentSpec,
        content::{Content, ContentBody, DataMessage},
        prelude::Uuid,
        protocol::{Aci, ServiceId},
    },
    manager::Registered,
    model::{identity::OnNewIdentity, messages::Received},
    proto::{
        data_message::{Delete, Reaction},
        sync_message::{Content as SyncContent, Sent},
        AttachmentPointer, GroupContextV2, ReceiptMessage, SyncMessage,
    },
    store::{ContentExt, ContentsStore, Store, Thread},
    Manager,
};
use presage_store_sqlite::SqliteStore;
mod calls;
pub use calls::CallPhase;
use calls::CallAction;
use presage::libsignal_service::zkgroup::profiles::ProfileKey;
use tokio::sync::mpsc;
use tracing::{error, warn};

/// Identificador de conversación apto para la UI: `u:<uuid>` o `g:<hex>`.
pub type ConvId = String;

const HISTORY_PAGE: usize = 150;
const RAW_SCAN: usize = 3000;

#[derive(Debug, Clone)]
pub struct ConvSummary {
    pub id: ConvId,
    pub title: String,
    pub is_group: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MsgKind {
    Text,
    /// Entrada del registro de llamadas (sincronizada desde el móvil).
    Call { missed: bool },
}

#[derive(Debug, Clone)]
pub struct ChatMessage {
    pub conv: ConvId,
    pub text: String,
    pub outgoing: bool,
    pub timestamp_ms: u64,
    pub kind: MsgKind,
    /// Identificador del mensaje: su timestamp de envío (también lo usan reacciones y borrados).
    pub id: u64,
    /// UUID del remitente.
    pub author: String,
    /// El mensaje lleva una imagen (llegará un `Event::Image`).
    pub has_image: bool,
    /// (quien reacciona, emoji)
    pub reactions: Vec<(String, String)>,
}

#[derive(Debug, Clone)]
pub struct ReactionEvt {
    pub conv: ConvId,
    pub target_id: u64,
    pub target_author: String,
    pub reactor: String,
    pub emoji: String,
    pub remove: bool,
}

/// Órdenes UI -> backend.
#[derive(Debug)]
pub enum Command {
    /// Vincular este dispositivo (la UI recibirá `Event::LinkUrl`).
    Link { device_name: String },
    Send { conv: ConvId, text: String, id: u64 },
    /// Enviar una foto, un audio u otro archivo desde disco.
    SendFile { conv: ConvId, path: String, id: u64 },
    React { conv: ConvId, target_id: u64, target_author: String, emoji: String, remove: bool },
    DeleteForMe { conv: ConvId, id: u64 },
    DeleteForEveryone { conv: ConvId, id: u64 },
    /// Confirmaciones de lectura: (autor, timestamps).
    SendRead { receipts: Vec<(String, Vec<u64>)> },
    UpdateProfile { name: String, about: String },
    /// Iniciar una llamada de audio o vídeo. Requiere el motor RingRTC (ver README).
    StartCall { conv: ConvId, video: bool },
    AcceptCall,
    HangupCall,
    MuteCall { muted: bool },
    /// Pide el historial reciente de una conversación (lee de SQLite, sin red).
    LoadHistory { conv: ConvId },
    /// Traer contactos y grupos del almacenamiento de Signal.
    SyncData,
    Shutdown,
}

/// Eventos backend -> UI.
#[derive(Debug)]
pub enum Event {
    /// No hay cuenta vinculada: la UI debe ofrecer vincular.
    NeedsLink,
    /// URL de provisioning para dibujar como QR.
    LinkUrl(String),
    /// Conversaciones leídas de la caché local (instantáneo, antes de la red).
    Conversations(Vec<ConvSummary>),
    History { conv: ConvId, messages: Vec<ChatMessage> },
    Message(ChatMessage),
    Reaction(ReactionEvt),
    Deleted { conv: ConvId, id: u64 },
    /// Imagen (bytes jpeg/png/webp/gif) de un mensaje.
    Image { conv: ConvId, id: u64, bytes: Vec<u8> },
    /// Foto de perfil de un contacto o de un grupo.
    Avatar { conv: ConvId, bytes: Vec<u8> },
    /// Datos de tu cuenta.
    Account { number: String, uuid: String, name: String, about: String },
    /// Último mensaje de cada conversación (se envían en segundo plano tras abrir).
    Preview { conv: ConvId, text: String, timestamp_ms: u64 },
    PreviewsDone,
    /// Alguien está llamando (aviso heurístico cuando no hay motor de llamadas).
    IncomingCall { conv: ConvId },
    /// Estado de una llamada de voz.
    Call { conv: ConvId, phase: CallPhase },
    /// Websocket conectado y cola pendiente sincronizada.
    Synced,
    /// Primera vez: la UI debe preguntar si se sincronizan los datos.
    AskSync,
    /// Resultado de `Command::SyncData`; `Some` lleva el motivo del fallo.
    SyncDone(Option<String>),
    Error(String),
}

#[derive(Clone)]
pub struct Handle {
    tx: mpsc::UnboundedSender<Command>,
}

impl Handle {
    pub fn send(&self, cmd: Command) {
        let _ = self.tx.send(cmd);
    }
}

/// Arranca el backend. Devuelve el handle de órdenes y el receptor de eventos.
pub fn spawn() -> (Handle, mpsc::UnboundedReceiver<Event>) {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (evt_tx, evt_rx) = mpsc::unbounded_channel();

    thread::Builder::new()
        .name("backend".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio runtime");
            let local = tokio::task::LocalSet::new();
            local.block_on(&rt, async move {
                if let Err(e) = run(cmd_rx, evt_tx.clone()).await {
                    error!(?e, "backend terminó con error");
                    let _ = evt_tx.send(Event::Error(format!("{e:#}")));
                }
            });
        })
        .expect("backend thread");

    (Handle { tx: cmd_tx }, evt_rx)
}

fn db_path() -> anyhow::Result<String> {
    let dirs = ProjectDirs::from("org", "rustsignal", "rustsignal").context("sin directorio de config")?;
    std::fs::create_dir_all(dirs.data_dir())?;
    Ok(dirs.data_dir().join("store.db3").display().to_string())
}

/// Passphrase de SQLCipher: variable de entorno o llavero del SO (se genera la primera vez).
fn passphrase() -> anyhow::Result<String> {
    if let Ok(p) = std::env::var("RUSTSIGNAL_PASSPHRASE") {
        return Ok(p);
    }
    let entry = keyring::Entry::new("rustsignal", "database").context("llavero no disponible")?;
    match entry.get_password() {
        Ok(p) => Ok(p),
        Err(keyring::Error::NoEntry) => {
            use rand::Rng;
            let p: String = rand::rng()
                .sample_iter(rand::distr::Alphanumeric)
                .take(48)
                .map(char::from)
                .collect();
            entry.set_password(&p).context("no se pudo guardar la clave en el llavero")?;
            Ok(p)
        }
        Err(e) => Err(anyhow::Error::new(e).context("no se pudo leer el llavero (define RUSTSIGNAL_PASSPHRASE como alternativa)")),
    }
}


fn data_dir() -> PathBuf {
    ProjectDirs::from("org", "rustsignal", "rustsignal")
        .map(|d| d.data_dir().to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."))
}

fn cache_file(kind: &str, name: &str) -> PathBuf {
    let dir = data_dir().join(kind);
    let _ = std::fs::create_dir_all(&dir);
    let safe: String = name.chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '_' }).collect();
    dir.join(safe)
}

struct MediaJob {
    conv: ConvId,
    id: u64,
    ptr: AttachmentPointer,
}

enum AvatarJob {
    Contact { conv: ConvId, uuid: Uuid, key: Vec<u8> },
    Group { conv: ConvId, key: [u8; 32], version: u32 },
}

/// Trabajo de fondo que se procesa de uno en uno sin frenar la recepción de mensajes.
enum Work {
    Preview(ConvId),
    Avatar(AvatarJob),
    Media(MediaJob),
    Account,
}

async fn run(
    mut cmds: mpsc::UnboundedReceiver<Command>,
    evt: mpsc::UnboundedSender<Event>,
) -> anyhow::Result<()> {
    let pass = passphrase()?;
    let store = SqliteStore::open_with_passphrase(&db_path()?, Some(&pass), OnNewIdentity::Trust).await?;

    let mut manager = match Manager::load_registered(store.clone()).await {
        Ok(m) => m,
        Err(_) => {
            let _ = evt.send(Event::NeedsLink);
            match wait_and_link(store.clone(), &mut cmds, &evt).await? {
                Some(m) => m,
                None => return Ok(()), // Shutdown
            }
        }
    };
    let own: Uuid = manager.registration_data().service_ids.aci;
    let own_number = manager.registration_data().phone_number.to_string();
    let device_id = manager.registration_data().device_id.unwrap_or(2);
    let (mut engine, mut call_rx) = match calls::CallEngine::new(device_id, own) {
        Ok((e, rx)) => (Some(e), Some(rx)),
        Err(e) => {
            warn!(%e, "llamadas desactivadas");
            (None, None)
        }
    };

    // 1) Pintar YA desde la caché local, sin tocar la red.
    let (convs, mut avatar_jobs) = list_conversations(&manager).await;
    let mut work: VecDeque<Work> = convs.iter().map(|c| Work::Preview(c.id.clone())).collect();
    let mut previews_left = work.len();
    let mut announce_previews = true;
    let _ = evt.send(Event::Conversations(convs));
    if previews_left == 0 {
        let _ = evt.send(Event::PreviewsDone);
    }
    work.push_back(Work::Account);
    let mut last_ring: HashMap<ConvId, Instant> = HashMap::new();
    let mut avatar_index: HashMap<ConvId, AvatarJob> = avatar_jobs.drain(..).map(|j| (job_conv(&j).clone(), j)).collect();

    let synced_marker = data_dir().join("synced");
    if !synced_marker.exists() {
        let _ = evt.send(Event::AskSync);
    }

    // 2) Conectar y sincronizar en segundo plano, atendiendo órdenes a la vez.
    let stream = manager.receive_messages().await.context("no se pudo abrir el stream")?;
    pin_mut!(stream);

    loop {
        tokio::select! {
            incoming = stream.next() => {
                let Some(incoming) = incoming else { break };
                match incoming {
                    Received::QueueEmpty => { let _ = evt.send(Event::Synced); }
                    Received::Content(c) => {
                        if let ContentBody::CallMessage(cm) = &c.body {
                            if c.metadata.sender.raw_uuid() != own {
                                if let Some(eng) = engine.as_mut() {
                                    let sender = c.metadata.sender.raw_uuid();
                                    let dev = u32::from(c.metadata.sender_device);
                                    if cm.offer.is_some() {
                                        refresh_relays(&manager, eng).await;
                                    }
                                    if let Some((local, remote)) = identity_keys(&store, sender, dev).await {
                                        let age = now_ms().saturating_sub(c.timestamp()) / 1000;
                                        eng.receive(&sender.to_string(), dev, cm, age, local, remote);
                                    } else {
                                        warn!("mensaje de llamada ignorado: falta la clave de identidad del contacto");
                                    }
                                } else if let Some(conv) = call_conv(&c, own) {
                                    let fresh = last_ring.get(&conv).is_none_or(|t| t.elapsed().as_secs() > 45);
                                    if fresh {
                                        last_ring.insert(conv.clone(), Instant::now());
                                        let _ = evt.send(Event::IncomingCall { conv });
                                    }
                                }
                            }
                        }
                        if let Some(r) = to_reaction(&c, own) {
                            let _ = evt.send(Event::Reaction(r));
                        } else if let Some((conv, id)) = to_delete(&c) {
                            if let Ok(t) = parse_conv(&conv) {
                                let mut st = manager.store().clone();
                                let _ = st.delete_message(&t, id).await;
                            }
                            let _ = evt.send(Event::Deleted { conv, id });
                        } else if let Some(m) = to_chat_message(&c, own) {
                            for ptr in image_pointers(&c) {
                                work.push_front(Work::Media(MediaJob { conv: m.conv.clone(), id: m.id, ptr: ptr.clone() }));
                            }
                            let _ = evt.send(Event::Message(m));
                        }
                    }
                    Received::DecryptionError(id) => warn!(?id, "error de descifrado"),
                }
            }
            _ = std::future::ready(()), if !work.is_empty() => {
                match work.pop_front() {
                    Some(Work::Preview(conv)) => {
                        if let Some(m) = last_message(&manager, &conv, own).await {
                            if let Some(job) = avatar_index.remove(&conv) {
                                work.push_back(Work::Avatar(job));
                            }
                            let _ = evt.send(Event::Preview { conv, text: m.text, timestamp_ms: m.timestamp_ms });
                        }
                        previews_left = previews_left.saturating_sub(1);
                        if previews_left == 0 && announce_previews {
                            let _ = evt.send(Event::PreviewsDone);
                        }
                    }
                    Some(Work::Avatar(job)) => {
                        if let Some((conv, bytes)) = fetch_avatar(&mut manager, job).await {
                            let _ = evt.send(Event::Avatar { conv, bytes });
                        }
                    }
                    Some(Work::Media(job)) => {
                        if let Some(bytes) = fetch_media(&manager, &job).await {
                            let _ = evt.send(Event::Image { conv: job.conv, id: job.id, bytes });
                        }
                    }
                    Some(Work::Account) => {
                        let (mut name, mut about) = (String::new(), String::new());
                        if let Ok(p) = manager.retrieve_profile().await {
                            name = p.name.map(|n| n.to_string()).unwrap_or_default();
                            about = p.about.unwrap_or_default();
                        }
                        let _ = evt.send(Event::Account { number: own_number.clone(), uuid: own.to_string(), name, about });
                    }
                    None => {}
                }
            }
            sig = recv_call(&mut call_rx) => {
                if let (Some(sig), Some(eng)) = (sig, engine.as_mut()) {
                    for action in eng.process(sig) {
                        match action {
                            CallAction::Ui(ev) => { let _ = evt.send(ev); }
                            CallAction::Send { peer, msg, call_id } => {
                                let ok = match Uuid::parse_str(&peer) {
                                    Ok(u) => match manager
                                        .send_message(ServiceId::from(Aci::from(u)), ContentBody::CallMessage(msg), now_ms())
                                        .await
                                    {
                                        Ok(_) => true,
                                        Err(e) => {
                                            warn!(%e, "no se pudo enviar la señalización de la llamada");
                                            false
                                        }
                                    },
                                    Err(_) => false,
                                };
                                eng.message_sent(call_id, ok);
                            }
                        }
                    }
                }
            }
            cmd = cmds.recv() => {
                match cmd {
                    None | Some(Command::Shutdown) => break,
                    Some(Command::Send { conv, text, id }) => {
                        if let Err(e) = send_text(&mut manager, &conv, &text, id).await {
                            let _ = evt.send(Event::Error(format!("envío fallido: {e:#}")));
                        }
                    }
                    Some(Command::SendFile { conv, path, id }) => {
                        match send_file(&mut manager, &conv, &path, id).await {
                            Ok(Some((id, bytes))) => { let _ = evt.send(Event::Image { conv, id, bytes }); }
                            Ok(None) => {}
                            Err(e) => { let _ = evt.send(Event::Error(format!("no se pudo enviar el archivo: {e:#}"))); }
                        }
                    }
                    Some(Command::React { conv, target_id, target_author, emoji, remove }) => {
                        let ts = now_ms();
                        let body: ContentBody = DataMessage {
                            reaction: Some(Reaction {
                                emoji: Some(emoji),
                                remove: Some(remove),
                                target_author_aci: Some(target_author),
                                target_sent_timestamp: Some(target_id),
                                ..Default::default()
                            }),
                            timestamp: Some(ts),
                            ..Default::default()
                        }.into();
                        if let Err(e) = send_body(&mut manager, &conv, body, ts).await {
                            let _ = evt.send(Event::Error(format!("reacción fallida: {e:#}")));
                        }
                    }
                    Some(Command::DeleteForMe { conv, id }) => {
                        if let Ok(t) = parse_conv(&conv) {
                            let mut st = manager.store().clone();
                            let _ = st.delete_message(&t, id).await;
                        }
                    }
                    Some(Command::DeleteForEveryone { conv, id }) => {
                        let ts = now_ms();
                        let body: ContentBody = DataMessage {
                            delete: Some(Delete { target_sent_timestamp: Some(id) }),
                            timestamp: Some(ts),
                            ..Default::default()
                        }.into();
                        match send_body(&mut manager, &conv, body, ts).await {
                            Ok(()) => {
                                if let Ok(t) = parse_conv(&conv) {
                                    let mut st = manager.store().clone();
                                    let _ = st.delete_message(&t, id).await;
                                }
                            }
                            Err(e) => { let _ = evt.send(Event::Error(format!("no se pudo borrar para todos: {e:#}"))); }
                        }
                    }
                    Some(Command::SendRead { receipts }) => {
                        for (author, timestamps) in receipts {
                            let Ok(u) = Uuid::parse_str(&author) else { continue };
                            let ts = now_ms();
                            let body = ContentBody::ReceiptMessage(ReceiptMessage {
                                r#type: Some(1), // READ
                                timestamp: timestamps,
                            });
                            if let Err(e) = manager.send_message(ServiceId::from(Aci::from(u)), body, ts).await {
                                warn!(%e, "no se pudo enviar la confirmación de lectura");
                            }
                        }
                    }
                    Some(Command::UpdateProfile { name, about }) => {
                        let (given, family) = match name.trim().split_once(' ') {
                            Some((g, f)) => (g.to_string(), Some(f.trim().to_string()).filter(|f| !f.is_empty())),
                            None => (name.trim().to_string(), None),
                        };
                        let about = Some(about).filter(|a| !a.trim().is_empty());
                        if let Err(e) = manager
                            .update_profile(ProfileName { given_name: given, family_name: family }, about, None)
                            .await
                        {
                            let _ = evt.send(Event::Error(format!("no se pudo guardar el perfil: {e}")));
                        }
                    }
                    Some(Command::LoadHistory { conv }) => {
                        let (messages, jobs) = load_history(&manager, &conv, own).await;
                        for j in jobs { work.push_front(Work::Media(j)); }
                        let _ = evt.send(Event::History { conv, messages });
                    }
                    Some(Command::StartCall { conv, video: _ }) => {
                        match (engine.as_mut(), parse_conv(&conv)) {
                            (Some(eng), Ok(Thread::Contact(sid))) => {
                                refresh_relays(&manager, eng).await;
                                if let Err(e) = eng.start_call(&sid.raw_uuid().to_string()) {
                                    let _ = evt.send(Event::Error(format!("no se pudo llamar: {e:#}")));
                                }
                            }
                            (Some(_), _) => {
                                let _ = evt.send(Event::Error("Solo se puede llamar a contactos individuales".into()));
                            }
                            (None, _) => {
                                let _ = evt.send(Event::Error("Llamadas: este build no incluye RingRTC (ver README)".into()));
                            }
                        }
                    }
                    Some(Command::AcceptCall) => { if let Some(e) = engine.as_mut() { e.accept(); } }
                    Some(Command::HangupCall) => { if let Some(e) = engine.as_mut() { e.hangup(); } }
                    Some(Command::MuteCall { muted }) => { if let Some(e) = engine.as_mut() { e.set_muted(muted); } }
                    Some(Command::Link { .. }) => {} // ya vinculado
                    Some(Command::SyncData) => match manager.sync_from_storage_service().await {
                        Ok(()) => {
                            let (convs, jobs) = list_conversations(&manager).await;
                            work.extend(convs.iter().map(|c| Work::Preview(c.id.clone())));
                            previews_left = work.iter().filter(|w| matches!(w, Work::Preview(_))).count();
                            announce_previews = false;
                            avatar_index.extend(jobs.into_iter().map(|j| (job_conv(&j).clone(), j)));
                            let _ = evt.send(Event::Conversations(convs));
                            if let Err(e) = std::fs::write(&synced_marker, b"") {
                                warn!(%e, "no se pudo recordar la sincronización");
                            }
                            let _ = evt.send(Event::SyncDone(None));
                        }
                        Err(e) => {
                            warn!(%e, "fallo al sincronizar");
                            let _ = evt.send(Event::SyncDone(Some(e.to_string())));
                        }
                    },
                }
            }
        }
    }
    Ok(())
}

/// Pide a Signal los relés TURN, necesarios para conectar a través de NAT y cortafuegos.
async fn refresh_relays<S: Store>(manager: &Manager<S, Registered>, engine: &mut calls::CallEngine) {
    match manager.calling_relays().await {
        Ok(relays) => engine.set_relays(relays),
        Err(e) => warn!(%e, "no se pudieron obtener los relés de llamada"),
    }
}

async fn recv_call(rx: &mut Option<tokio::sync::mpsc::UnboundedReceiver<calls::CallSignal>>) -> Option<calls::CallSignal> {
    match rx {
        Some(r) => r.recv().await,
        None => std::future::pending().await,
    }
}

/// Claves públicas de identidad (propia y del otro dispositivo) que RingRTC necesita para cifrar la llamada.
async fn identity_keys(store: &SqliteStore, remote: Uuid, remote_device: u32) -> Option<(Vec<u8>, Vec<u8>)> {
    use presage::libsignal_service::protocol::{DeviceId, IdentityKeyStore, ProtocolAddress};
    let ps = store.aci_protocol_store();
    let local = ps.get_identity_key_pair().await.ok()?.identity_key().serialize()[1..].to_vec();
    let addr = ProtocolAddress::new(remote.to_string(), DeviceId::new(u8::try_from(remote_device).ok()?).ok()?);
    let remote_key = ps.get_identity(&addr).await.ok()??.serialize()[1..].to_vec();
    Some((local, remote_key))
}

fn job_conv(j: &AvatarJob) -> &ConvId {
    match j {
        AvatarJob::Contact { conv, .. } | AvatarJob::Group { conv, .. } => conv,
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Espera la orden `Link`, genera la URL del QR y completa el vínculo.
async fn wait_and_link(
    store: SqliteStore,
    cmds: &mut mpsc::UnboundedReceiver<Command>,
    evt: &mpsc::UnboundedSender<Event>,
) -> anyhow::Result<Option<Manager<SqliteStore, Registered>>> {
    let device_name = loop {
        match cmds.recv().await {
            Some(Command::Link { device_name }) => break device_name,
            Some(Command::Shutdown) | None => return Ok(None),
            Some(_) => {}
        }
    };

    let (url_tx, url_rx) = oneshot::channel();
    let (manager, _) = future::join(
        Manager::link_secondary_device(store, SignalServers::Production, device_name, url_tx),
        async {
            match url_rx.await {
                Ok(url) => { let _ = evt.send(Event::LinkUrl(url.to_string())); }
                Err(e) => error!(%e, "vinculación cancelada"),
            }
        },
    )
    .await;
    Ok(Some(manager.context("fallo al vincular el dispositivo")?))
}

fn conv_id(t: &Thread) -> ConvId {
    match t {
        Thread::Contact(sid) => format!("u:{}", sid.raw_uuid()),
        Thread::Group(key) => format!("g:{}", key.iter().map(|b| format!("{b:02x}")).collect::<String>()),
    }
}


fn parse_conv(id: &str) -> anyhow::Result<Thread> {
    if let Some(u) = id.strip_prefix("u:") {
        let uuid = Uuid::parse_str(u)?;
        Ok(Thread::Contact(ServiceId::from(Aci::from(uuid))))
    } else if let Some(h) = id.strip_prefix("g:") {
        let mut key = [0u8; 32];
        anyhow::ensure!(h.len() == 64, "clave de grupo inválida");
        for (i, b) in key.iter_mut().enumerate() {
            *b = u8::from_str_radix(&h[i * 2..i * 2 + 2], 16)?;
        }
        Ok(Thread::Group(key))
    } else {
        anyhow::bail!("id de conversación desconocido: {id}")
    }
}

async fn list_conversations<S: Store>(manager: &Manager<S, Registered>) -> (Vec<ConvSummary>, Vec<AvatarJob>) {
    let mut contacts: Vec<(u32, ConvSummary)> = Vec::new();
    let mut jobs = Vec::new();
    if let Ok(iter) = manager.store().contacts().await {
        for c in iter.flatten() {
            let title = if c.name.is_empty() {
                c.phone_number.map(|p| p.to_string()).unwrap_or_else(|| c.uuid.to_string())
            } else {
                c.name
            };
            let id = format!("u:{}", c.uuid);
            if c.profile_key.len() == 32 {
                jobs.push(AvatarJob::Contact { conv: id.clone(), uuid: c.uuid, key: c.profile_key });
            }
            contacts.push((c.inbox_position, ConvSummary { id, title, is_group: false }));
        }
    }
    // Mismo orden de bandeja que el móvil.
    contacts.sort_by_key(|(pos, _)| *pos);
    let mut out: Vec<ConvSummary> = Vec::new();
    if let Ok(iter) = manager.store().groups().await {
        for (key, g) in iter.flatten() {
            let id = conv_id(&Thread::Group(key));
            jobs.push(AvatarJob::Group { conv: id.clone(), key, version: g.revision });
            out.push(ConvSummary { id, title: g.title, is_group: true });
        }
    }
    out.extend(contacts.into_iter().map(|(_, c)| c));
    (out, jobs)
}

async fn last_message<S: Store>(manager: &Manager<S, Registered>, conv: &str, own: Uuid) -> Option<ChatMessage> {
    let thread = parse_conv(conv).ok()?;
    let iter = manager.store().messages(&thread, ..).await.ok()?;
    iter.rev().flatten().find_map(|c| to_chat_message(&c, own))
}

/// Últimos mensajes con reacciones y borrados ya aplicados, más las imágenes por descargar.
async fn load_history<S: Store>(
    manager: &Manager<S, Registered>,
    conv: &str,
    own: Uuid,
) -> (Vec<ChatMessage>, Vec<MediaJob>) {
    let Ok(thread) = parse_conv(conv) else { return (vec![], vec![]) };
    let Ok(iter) = manager.store().messages(&thread, ..).await else { return (vec![], vec![]) };

    let mut msgs: Vec<ChatMessage> = Vec::new();
    let mut jobs: Vec<MediaJob> = Vec::new();
    let mut reactions: Vec<ReactionEvt> = Vec::new();
    let mut deleted: HashSet<u64> = HashSet::new();

    // De más nuevo a más antiguo: así leemos solo lo necesario.
    for c in iter.rev().flatten().take(RAW_SCAN) {
        if let Some((_, id)) = to_delete(&c) {
            deleted.insert(id);
        } else if let Some(r) = to_reaction(&c, own) {
            reactions.push(r);
        } else if msgs.len() < HISTORY_PAGE {
            if let Some(m) = to_chat_message(&c, own) {
                for ptr in image_pointers(&c) {
                    jobs.push(MediaJob { conv: m.conv.clone(), id: m.id, ptr: ptr.clone() });
                }
                msgs.push(m);
            }
        }
    }
    msgs.retain(|m| !deleted.contains(&m.id));
    jobs.retain(|j| !deleted.contains(&j.id));
    msgs.reverse();
    reactions.reverse(); // más antiguas primero: la última reacción de cada persona gana
    for r in &reactions {
        if let Some(m) = msgs.iter_mut().find(|m| m.id == r.target_id) {
            apply_reaction(m, r);
        }
    }
    (msgs, jobs)
}

pub fn apply_reaction(m: &mut ChatMessage, r: &ReactionEvt) {
    m.reactions.retain(|(who, _)| *who != r.reactor);
    if !r.remove {
        m.reactions.push((r.reactor.clone(), r.emoji.clone()));
    }
}

async fn send_body<S: Store>(
    manager: &mut Manager<S, Registered>,
    conv: &str,
    body: ContentBody,
    ts: u64,
) -> anyhow::Result<()> {
    match parse_conv(conv)? {
        Thread::Contact(sid) => { manager.send_message(sid, body, ts).await?; }
        Thread::Group(key) => { manager.send_message_to_group(&key, body, ts).await?; }
    }
    Ok(())
}

async fn send_text<S: Store>(manager: &mut Manager<S, Registered>, conv: &str, text: &str, ts: u64) -> anyhow::Result<()> {
    let body: ContentBody =
        DataMessage { body: Some(text.to_owned()), timestamp: Some(ts), ..Default::default() }.into();
    send_body(manager, conv, body, ts).await
}

fn mime_of(path: &str) -> &'static str {
    match path.rsplit('.').next().map(|e| e.to_ascii_lowercase()).as_deref() {
        Some("jpg") | Some("jpeg") => "image/jpeg",
        Some("png") => "image/png",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("mp3") => "audio/mpeg",
        Some("ogg") | Some("opus") | Some("oga") => "audio/ogg",
        Some("m4a") | Some("aac") => "audio/aac",
        Some("wav") => "audio/wav",
        Some("flac") => "audio/flac",
        Some("mp4") => "video/mp4",
        Some("webm") => "video/webm",
        Some("pdf") => "application/pdf",
        _ => "application/octet-stream",
    }
}

/// Sube un archivo y lo envía. Si es una imagen devuelve (id, bytes) para mostrarla.
async fn send_file<S: Store>(
    manager: &mut Manager<S, Registered>,
    conv: &str,
    path: &str,
    ts: u64,
) -> anyhow::Result<Option<(u64, Vec<u8>)>> {
    let bytes = std::fs::read(path).with_context(|| format!("no se pudo leer {path}"))?;
    let mime = mime_of(path);
    let file_name = std::path::Path::new(path).file_name().map(|n| n.to_string_lossy().to_string());
    let spec = AttachmentSpec {
        content_type: mime.to_string(),
        length: bytes.len(),
        file_name,
        preview: None,
        voice_note: None,
        borderless: None,
        width: None,
        height: None,
        caption: None,
        blur_hash: None,
    };
    let ptr = manager
        .upload_attachment(spec, bytes.clone())
        .await?
        .map_err(|e| anyhow::anyhow!("subida fallida: {e}"))?;
    let body: ContentBody =
        DataMessage { attachments: vec![ptr], timestamp: Some(ts), ..Default::default() }.into();
    send_body(manager, conv, body, ts).await?;
    Ok(mime.starts_with("image/").then_some((ts, bytes)))
}

/// Imagen de un mensaje: caché en disco o descarga.
async fn fetch_media<S: Store>(manager: &Manager<S, Registered>, job: &MediaJob) -> Option<Vec<u8>> {
    let path = cache_file("media", &format!("{}_{}", job.conv, job.id));
    if let Ok(b) = std::fs::read(&path) {
        if !b.is_empty() {
            return Some(b);
        }
    }
    let bytes = manager.get_attachment(&job.ptr).await.ok()?;
    let _ = std::fs::write(&path, &bytes);
    Some(bytes)
}

/// Foto de perfil: caché en disco (3 días) o descarga. Un archivo vacío significa "sin foto".
async fn fetch_avatar<S: Store>(manager: &mut Manager<S, Registered>, job: AvatarJob) -> Option<(ConvId, Vec<u8>)> {
    let conv = job_conv(&job).clone();
    let path = cache_file("avatars", &conv);
    if let Ok(meta) = std::fs::metadata(&path) {
        let age = meta.modified().ok().and_then(|m| m.elapsed().ok()).map(|d| d.as_secs()).unwrap_or(u64::MAX);
        let limit = if meta.len() == 0 { 86_400 } else { 3 * 86_400 };
        if age < limit {
            let b = std::fs::read(&path).ok()?;
            return (!b.is_empty()).then_some((conv, b));
        }
    }
    let bytes = match job {
        AvatarJob::Contact { uuid, key, .. } => {
            let pk = ProfileKey::create(key.try_into().ok()?);
            manager.retrieve_profile_avatar_by_uuid(uuid, pk).await.ok().flatten()
        }
        AvatarJob::Group { key, version, .. } => {
            let ctx = GroupContextV2 { master_key: Some(key.to_vec()), revision: Some(version), ..Default::default() };
            manager.retrieve_group_avatar(ctx).await.ok().flatten()
        }
    };
    let _ = std::fs::write(&path, bytes.as_deref().unwrap_or(&[]));
    bytes.filter(|b| !b.is_empty()).map(|b| (conv, b))
}

/// Conversación de la que llega una llamada entrante (oferta de llamada 1:1).
fn call_conv(c: &Content, own: Uuid) -> Option<ConvId> {
    if c.metadata.sender.raw_uuid() == own {
        return None;
    }
    match &c.body {
        ContentBody::CallMessage(cm) if cm.offer.is_some() => Thread::try_from(c).ok().map(|t| conv_id(&t)),
        _ => None,
    }
}

/// El DataMessage de un contenido y si lo enviamos nosotros (en este u otro dispositivo).
fn data_of(c: &Content, own: Uuid) -> Option<(&DataMessage, bool)> {
    match &c.body {
        ContentBody::DataMessage(d) => Some((d, c.metadata.sender.raw_uuid() == own)),
        ContentBody::SynchronizeMessage(SyncMessage {
            content: Some(SyncContent::Sent(Sent { message: Some(d), .. })),
            ..
        }) => Some((d, true)),
        _ => None,
    }
}

fn is_image(a: &AttachmentPointer) -> bool {
    a.content_type.as_deref().is_some_and(|t| t.starts_with("image/"))
}

fn image_pointers(c: &Content) -> Vec<&AttachmentPointer> {
    let atts: &[AttachmentPointer] = match &c.body {
        ContentBody::DataMessage(d) => &d.attachments,
        ContentBody::SynchronizeMessage(SyncMessage {
            content: Some(SyncContent::Sent(Sent { message: Some(d), .. })),
            ..
        }) => &d.attachments,
        _ => &[],
    };
    atts.iter().filter(|a| is_image(a)).take(1).collect()
}

fn to_reaction(c: &Content, own: Uuid) -> Option<ReactionEvt> {
    let (d, outgoing) = data_of(c, own)?;
    let r = d.reaction.as_ref()?;
    let thread = Thread::try_from(c).ok()?;
    Some(ReactionEvt {
        conv: conv_id(&thread),
        target_id: r.target_sent_timestamp?,
        target_author: r.target_author_aci.clone().unwrap_or_default(),
        reactor: if outgoing { own.to_string() } else { c.metadata.sender.raw_uuid().to_string() },
        emoji: r.emoji.clone()?,
        remove: r.remove.unwrap_or(false),
    })
}

fn to_delete(c: &Content) -> Option<(ConvId, u64)> {
    let d = match &c.body {
        ContentBody::DataMessage(d) => d,
        ContentBody::SynchronizeMessage(SyncMessage {
            content: Some(SyncContent::Sent(Sent { message: Some(d), .. })),
            ..
        }) => d,
        _ => return None,
    };
    let id = d.delete.as_ref()?.target_sent_timestamp?;
    let thread = Thread::try_from(c).ok()?;
    Some((conv_id(&thread), id))
}

/// Texto, imagen/archivo (recibidos o enviados) o entrada del registro de llamadas.
fn to_chat_message(c: &Content, own: Uuid) -> Option<ChatMessage> {
    let thread = Thread::try_from(c).ok()?;
    let sender = c.metadata.sender.raw_uuid().to_string();

    if let Some((d, outgoing)) = data_of(c, own) {
        if d.reaction.is_some() || d.delete.is_some() {
            return None;
        }
        let has_image = d.attachments.iter().any(is_image);
        let mut text = d.body.clone().unwrap_or_default();
        if text.is_empty() && !has_image {
            if let Some(a) = d.attachments.first() {
                let name = a.file_name.clone().unwrap_or_default();
                let icon = match a.content_type.as_deref() {
                    Some(t) if t.starts_with("audio/") => "🎵",
                    Some(t) if t.starts_with("video/") => "🎬",
                    _ => "📎",
                };
                text = format!("{icon} {name}").trim_end().to_string();
            }
        }
        if text.is_empty() && !has_image {
            return None;
        }
        let id = d.timestamp.unwrap_or_else(|| c.timestamp());
        return Some(ChatMessage {
            conv: conv_id(&thread),
            text,
            outgoing,
            timestamp_ms: id,
            kind: MsgKind::Text,
            id,
            author: if outgoing { own.to_string() } else { sender },
            has_image,
            reactions: vec![],
        });
    }

    let ts = c.timestamp();
    if let ContentBody::SynchronizeMessage(SyncMessage { content: Some(SyncContent::CallEvent(ev)), .. }) = &c.body {
        let incoming = ev.direction == Some(1);
        let (label, missed) = match (incoming, ev.event) {
            (true, Some(1)) => ("Llamada entrante", false),
            (true, Some(2)) => ("Llamada no atendida", true),
            (false, Some(1)) => ("Llamada saliente", false),
            (false, Some(2)) => ("Llamada saliente sin respuesta", false),
            _ => return None,
        };
        let label = if ev.r#type == Some(2) { label.replace("Llamada", "Videollamada") } else { label.to_string() };
        let ts = ev.timestamp.unwrap_or(ts);
        return Some(ChatMessage {
            conv: conv_id(&thread),
            text: label,
            outgoing: !incoming,
            timestamp_ms: ts,
            kind: MsgKind::Call { missed },
            id: ts,
            author: sender,
            has_image: false,
            reactions: vec![],
        });
    }
    None
}
