use std::{cell::RefCell, collections::HashMap, path::PathBuf, rc::Rc};

use chrono::{DateTime, Local};
use rustsignal_core::{
    apply_reaction, spawn, CallPhase, ChatMessage, Command, ConvSummary, Event, Handle, MsgKind, ReactionEvt,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use slint::winit_030::WinitWindowAccessor;
use slint::{
    CloseRequestResponse, Color, ComponentHandle, Image, ModelRc, Rgba8Pixel, SharedPixelBuffer,
    SharedString, VecModel, Weak,
};

slint::include_modules!();

const ACCENTS: [(u8, u8, u8); 8] = [
    (0x7a, 0x2f, 0xd0), (0x3a, 0x76, 0xf0), (0x1f, 0x9d, 0x6a), (0xe0, 0x7a, 0x1f),
    (0xd0, 0x3f, 0x4f), (0xc9, 0x3a, 0xb0), (0x1f, 0x8f, 0xb8), (0x6b, 0x7a, 0x1f),
];

// ---------- Ajustes (se guardan en ~/.config/rustsignal/settings.json) ----------

#[derive(Serialize, Deserialize, Clone)]
#[serde(default)]
struct Settings {
    notifications: bool,
    notify_content: i32,
    notify_calls: bool,
    read_receipts: bool,
    minimize_on_close: bool,
    dark: bool,
    accent: i32,
    font_size: i32,
    pin_hash: Option<String>,
    pin_salt: String,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            notifications: true,
            notify_content: 0,
            notify_calls: true,
            read_receipts: true,
            minimize_on_close: true,
            dark: true,
            accent: 0,
            font_size: 1,
            pin_hash: None,
            pin_salt: String::new(),
        }
    }
}

fn settings_path() -> Option<PathBuf> {
    directories::ProjectDirs::from("org", "rustsignal", "rustsignal").map(|d| d.config_dir().join("settings.json"))
}

fn load_settings() -> Settings {
    settings_path()
        .and_then(|p| std::fs::read_to_string(p).ok())
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or_default()
}

fn save_settings(s: &Settings) {
    if let Some(p) = settings_path() {
        if let Some(dir) = p.parent() {
            let _ = std::fs::create_dir_all(dir);
        }
        if let Ok(json) = serde_json::to_string_pretty(s) {
            let _ = std::fs::write(p, json);
        }
    }
}

fn hash_pin(salt: &str, pin: &str) -> String {
    let mut h = Sha256::new();
    h.update(salt.as_bytes());
    h.update(pin.as_bytes());
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

// ---------- Estado de la UI ----------

#[derive(Clone)]
struct Row {
    id: String,
    title: String,
    last: String,
    ts: u64,
    unread: i32,
    is_group: bool,
}

struct State {
    all: Vec<Row>,
    filter: String,
    convs: Rc<VecModel<Conv>>,
    msgs: Rc<VecModel<Msg>>,
    selected: String,
    cur: Vec<ChatMessage>,
    images: HashMap<u64, Image>,
    avatars: HashMap<String, Image>,
    pending_read: HashMap<String, Vec<(String, u64)>>,
    settings: Settings,
    own: String,
}

thread_local! {
    // Solo se toca desde el hilo de la UI.
    static STATE: RefCell<Option<State>> = const { RefCell::new(None) };
}

fn with_state<R>(f: impl FnOnce(&mut State) -> R) -> Option<R> {
    STATE.with(|s| s.borrow_mut().as_mut().map(f))
}

/// Evento ya preparado para la UI (las imágenes se decodifican fuera del hilo de la UI).
enum Ui {
    Core(Event),
    Img { conv: String, id: u64, buf: SharedPixelBuffer<Rgba8Pixel> },
    Av { conv: String, buf: SharedPixelBuffer<Rgba8Pixel> },
}

fn decode(bytes: &[u8], max: u32) -> Option<SharedPixelBuffer<Rgba8Pixel>> {
    let img = image::load_from_memory(bytes).ok()?.thumbnail(max, max).to_rgba8();
    let (w, h) = img.dimensions();
    Some(SharedPixelBuffer::clone_from_slice(img.as_raw(), w, h))
}

fn main() {
    tracing_subscriber::fmt().with_env_filter("info").init();

    // La ventana se crea PRIMERO: lo caro (SQLite, red) ocurre en el backend.
    let ui = App::new().unwrap();
    let convs = Rc::new(VecModel::<Conv>::default());
    let msgs = Rc::new(VecModel::<Msg>::default());
    ui.set_convs(ModelRc::from(convs.clone()));
    ui.set_msgs(ModelRc::from(msgs.clone()));

    let settings = load_settings();
    apply_settings_to_ui(&ui, &settings);
    ui.set_locked(settings.pin_hash.is_some());
    STATE.with(|s| {
        *s.borrow_mut() = Some(State {
            all: vec![],
            filter: String::new(),
            convs,
            msgs,
            selected: String::new(),
            cur: vec![],
            images: HashMap::new(),
            avatars: HashMap::new(),
            pending_read: HashMap::new(),
            settings,
            own: String::new(),
        })
    });

    let (handle, mut events) = spawn();
    RECEIPTS.with(|r| *r.borrow_mut() = Some(handle.clone()));

    ui.on_link_requested({
        let h: Handle = handle.clone();
        move || h.send(Command::Link { device_name: "Rustsignal".into() })
    });

    ui.on_sync_requested({
        let h: Handle = handle.clone();
        move || h.send(Command::SyncData)
    });

    ui.on_select({
        let h = handle.clone();
        let weak = ui.as_weak();
        move |id: SharedString| {
            let mut receipts = vec![];
            with_state(|st| {
                st.selected = id.to_string();
                st.cur.clear();
                st.images.clear();
                st.msgs.set_vec(vec![]);
                if let Some(r) = st.all.iter_mut().find(|r| r.id == st.selected) {
                    r.unread = 0;
                }
                if let Some(p) = st.pending_read.remove(&st.selected) {
                    if st.settings.read_receipts {
                        receipts = group_receipts(p);
                    }
                }
                refresh(st);
            });
            if !receipts.is_empty() {
                h.send(Command::SendRead { receipts });
            }
            if let Some(ui) = weak.upgrade() {
                ui.set_selected(id.clone());
                with_state(|st| set_header(&ui, st));
            }
            h.send(Command::LoadHistory { conv: id.to_string() });
        }
    });

    ui.on_search(|q: SharedString| {
        with_state(|st| {
            st.filter = q.to_string();
            refresh(st);
        });
    });

    ui.on_send({
        let h = handle.clone();
        move |text: SharedString| {
            let text = text.trim().to_string();
            if text.is_empty() {
                return;
            }
            let Some(conv) = with_state(|st| st.selected.clone()).filter(|c| !c.is_empty()) else { return };
            let now = now_ms();
            // Envío optimista: el mensaje aparece al instante.
            with_state(|st| {
                add_outgoing(st, &conv, &text, now, false);
            });
            h.send(Command::Send { conv, text, id: now });
        }
    });

    ui.on_attach({
        let h = handle.clone();
        let weak = ui.as_weak();
        move || {
            let Some(conv) = with_state(|st| st.selected.clone()).filter(|c| !c.is_empty()) else { return };
            let h = h.clone();
            let weak = weak.clone();
            // El diálogo del sistema bloquea: va en su propio hilo.
            std::thread::spawn(move || {
                let Some(path) = rfd::FileDialog::new().set_title("Enviar foto, audio o archivo").pick_file() else {
                    return;
                };
                let name = path.file_name().map(|n| n.to_string_lossy().to_string()).unwrap_or_default();
                let ext = path.extension().map(|e| e.to_string_lossy().to_lowercase()).unwrap_or_default();
                let is_img = matches!(ext.as_str(), "jpg" | "jpeg" | "png" | "gif" | "webp");
                let icon = if matches!(ext.as_str(), "mp3" | "ogg" | "opus" | "oga" | "m4a" | "aac" | "wav" | "flac") {
                    "🎵"
                } else {
                    "📎"
                };
                let now = now_ms();
                h.send(Command::SendFile { conv: conv.clone(), path: path.to_string_lossy().to_string(), id: now });
                let _ = slint::invoke_from_event_loop(move || {
                    let text = if is_img { String::new() } else { format!("{icon} {name}") };
                    with_state(|st| add_outgoing(st, &conv, &text, now, is_img));
                    let _ = weak;
                });
            });
        }
    });

    ui.on_react({
        let h = handle.clone();
        move |id: SharedString, author: SharedString, emoji: SharedString, remove: bool| {
            let Ok(target_id) = id.parse::<u64>() else { return };
            let Some((conv, remove)) = with_state(|st| {
                let own = st.own.clone();
                let mut remove = remove;
                let emoji = emoji.to_string();
                if let Some(m) = st.cur.iter_mut().find(|m| m.id == target_id) {
                    if m.reactions.iter().any(|(w, e)| *w == own && *e == emoji) {
                        remove = true; // pulsar la misma reacción la quita
                    }
                    let r = ReactionEvt {
                        conv: m.conv.clone(),
                        target_id,
                        target_author: author.to_string(),
                        reactor: own,
                        emoji,
                        remove,
                    };
                    apply_reaction(m, &r);
                }
                rebuild_msgs(st);
                (st.selected.clone(), remove)
            }) else {
                return;
            };
            h.send(Command::React {
                conv,
                target_id,
                target_author: author.to_string(),
                emoji: emoji.to_string(),
                remove,
            });
        }
    });

    ui.on_delete_me({
        let h = handle.clone();
        move |id: SharedString| {
            let Ok(mid) = id.parse::<u64>() else { return };
            if let Some(conv) = with_state(|st| {
                st.cur.retain(|m| m.id != mid);
                rebuild_msgs(st);
                st.selected.clone()
            }) {
                h.send(Command::DeleteForMe { conv, id: mid });
            }
        }
    });
    ui.on_delete_all({
        let h = handle.clone();
        move |id: SharedString| {
            let Ok(mid) = id.parse::<u64>() else { return };
            if let Some(conv) = with_state(|st| {
                st.cur.retain(|m| m.id != mid);
                rebuild_msgs(st);
                st.selected.clone()
            }) {
                h.send(Command::DeleteForEveryone { conv, id: mid });
            }
        }
    });

    ui.on_call({
        let h = handle.clone();
        move |video| {
            if let Some(conv) = with_state(|st| st.selected.clone()).filter(|c| !c.is_empty()) {
                h.send(Command::StartCall { conv, video });
            }
        }
    });
    ui.on_call_accept({
        let h = handle.clone();
        move || h.send(Command::AcceptCall)
    });
    ui.on_call_hangup({
        let h = handle.clone();
        move || h.send(Command::HangupCall)
    });
    ui.on_call_mute({
        let h = handle.clone();
        move |muted| h.send(Command::MuteCall { muted })
    });
    ui.on_quit(|| {
        let _ = slint::quit_event_loop();
    });

    // ---- Bloqueo con PIN ----
    ui.on_unlock({
        let weak = ui.as_weak();
        move |pin: SharedString| {
            let ok = with_state(|st| {
                st.settings.pin_hash.as_deref() == Some(hash_pin(&st.settings.pin_salt, &pin).as_str())
            })
            .unwrap_or(false);
            if let Some(ui) = weak.upgrade() {
                if ok {
                    ui.set_locked(false);
                    ui.set_lock_error("".into());
                } else {
                    ui.set_lock_error("PIN incorrecto".into());
                }
            }
        }
    });

    // ---- Ajustes ----
    let prefs = ui.global::<Prefs>();
    prefs.on_changed({
        let weak = ui.as_weak();
        move || {
            if let Some(ui) = weak.upgrade() {
                let p = ui.global::<Prefs>();
                let t = ui.global::<Theme>();
                with_state(|st| {
                    st.settings.notifications = p.get_notifications();
                    st.settings.notify_content = p.get_notify_content();
                    st.settings.notify_calls = p.get_notify_calls();
                    st.settings.read_receipts = p.get_read_receipts();
                    st.settings.minimize_on_close = p.get_minimize_on_close();
                    st.settings.accent = p.get_accent_index();
                    st.settings.font_size = p.get_font_size();
                    st.settings.dark = t.get_dark();
                    save_settings(&st.settings);
                });
            }
        }
    });
    prefs.on_save_profile({
        let h = handle.clone();
        move |name, about| h.send(Command::UpdateProfile { name: name.to_string(), about: about.to_string() })
    });
    prefs.on_set_pin({
        let weak = ui.as_weak();
        move |pin: SharedString| {
            if pin.len() < 4 {
                return;
            }
            with_state(|st| {
                st.settings.pin_salt = format!("{:x}", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0));
                st.settings.pin_hash = Some(hash_pin(&st.settings.pin_salt, &pin));
                save_settings(&st.settings);
            });
            if let Some(ui) = weak.upgrade() {
                ui.global::<Prefs>().set_lock_enabled(true);
            }
        }
    });
    prefs.on_clear_pin({
        let weak = ui.as_weak();
        move || {
            with_state(|st| {
                st.settings.pin_hash = None;
                save_settings(&st.settings);
            });
            if let Some(ui) = weak.upgrade() {
                ui.global::<Prefs>().set_lock_enabled(false);
            }
        }
    });

    // Cerrar la ventana la minimiza (si está activado): la app sigue viva para notificar.
    let weak = ui.as_weak();
    ui.window().on_close_requested(move || {
        let minimize = with_state(|st| st.settings.minimize_on_close).unwrap_or(true);
        if minimize {
            if let Some(ui) = weak.upgrade() {
                ui.window().set_minimized(true);
            }
            CloseRequestResponse::KeepWindowShown
        } else {
            CloseRequestResponse::HideWindow
        }
    });

    // RUSTSIGNAL_DEMO=1: datos de ejemplo para ver la interfaz sin cuenta (solo desarrollo).
    let demo = std::env::var_os("RUSTSIGNAL_DEMO").is_some();
    if demo {
        load_demo(&ui);
    }

    // Puente backend (tokio) -> bucle de eventos de Slint. Aquí se decodifican las imágenes.
    let weak = ui.as_weak();
    std::thread::spawn(move || {
        while let Some(ev) = events.blocking_recv() {
            if demo {
                continue;
            }
            let item = match ev {
                Event::Image { conv, id, bytes } => match decode(&bytes, 768) {
                    Some(buf) => Ui::Img { conv, id, buf },
                    None => continue,
                },
                Event::Avatar { conv, bytes } => match decode(&bytes, 128) {
                    Some(buf) => Ui::Av { conv, buf },
                    None => continue,
                },
                other => Ui::Core(other),
            };
            let weak = weak.clone();
            let _ = slint::invoke_from_event_loop(move || apply(weak, item));
        }
    });

    ui.run().unwrap();
    handle.send(Command::Shutdown);
}

fn apply_settings_to_ui(ui: &App, s: &Settings) {
    let t = ui.global::<Theme>();
    t.set_dark(s.dark);
    let (r, g, b) = ACCENTS[(s.accent.clamp(0, 7)) as usize];
    t.set_accent(Color::from_rgb_u8(r, g, b));
    t.set_scale(match s.font_size {
        0 => 0.88,
        2 => 1.18,
        _ => 1.0,
    });
    let p = ui.global::<Prefs>();
    p.set_notifications(s.notifications);
    p.set_notify_content(s.notify_content);
    p.set_notify_calls(s.notify_calls);
    p.set_read_receipts(s.read_receipts);
    p.set_minimize_on_close(s.minimize_on_close);
    p.set_accent_index(s.accent);
    p.set_font_size(s.font_size);
    p.set_lock_enabled(s.pin_hash.is_some());
}

fn group_receipts(p: Vec<(String, u64)>) -> Vec<(String, Vec<u64>)> {
    let mut map: HashMap<String, Vec<u64>> = HashMap::new();
    for (a, ts) in p {
        map.entry(a).or_default().push(ts);
    }
    map.into_iter().collect()
}

fn add_outgoing(st: &mut State, conv: &str, text: &str, now: u64, has_image: bool) {
    if st.selected == conv {
        st.cur.push(ChatMessage {
            conv: conv.to_string(),
            text: text.to_string(),
            outgoing: true,
            timestamp_ms: now,
            kind: MsgKind::Text,
            id: now,
            author: st.own.clone(),
            has_image,
            reactions: vec![],
        });
        rebuild_msgs(st);
    }
    let preview = if text.is_empty() { "📷 Foto" } else { text };
    touch(st, conv, preview, now, false);
    refresh(st);
}

fn apply(weak: Weak<App>, item: Ui) {
    let Some(ui) = weak.upgrade() else { return };
    let focused = ui.window().with_winit_window(|w| w.has_focus()).unwrap_or(false);
    let mut receipts: Vec<(String, Vec<u64>)> = vec![];
    let mut send_receipts = false;
    with_state(|st| match item {
        Ui::Img { conv, id, buf } => {
            if conv == st.selected {
                st.images.insert(id, Image::from_rgba8(buf));
                rebuild_msgs(st);
            }
        }
        Ui::Av { conv, buf } => {
            st.avatars.insert(conv.clone(), Image::from_rgba8(buf));
            refresh(st);
            if conv == st.selected {
                set_header(&ui, st);
            }
        }
        Ui::Core(ev) => match ev {
            Event::NeedsLink => {
                ui.set_linked(false);
                ui.set_status("Listo para vincular".into());
            }
            Event::LinkUrl(url) => {
                ui.set_qr(make_qr(&url));
                ui.set_status("Escanea el código con Signal en tu móvil".into());
            }
            Event::Conversations(list) => {
                ui.set_linked(true);
                // Al volver a listar (tras sincronizar) se conserva lo que ya se veía.
                let mut old: HashMap<_, _> = st.all.drain(..).map(|r| (r.id.clone(), r)).collect();
                st.all = list
                    .into_iter()
                    .map(|c: ConvSummary| {
                        let (last, ts, unread) =
                            old.remove(&c.id).map(|r| (r.last, r.ts, r.unread)).unwrap_or_default();
                        Row { id: c.id, title: c.title, last, ts, unread, is_group: c.is_group }
                    })
                    .collect();
                st.all.sort_by(|a, b| b.ts.cmp(&a.ts));
                ui.set_status("Cargando conversaciones…".into());
                refresh(st);
            }
            Event::Preview { conv, text, timestamp_ms } => {
                if let Some(r) = st.all.iter_mut().find(|r| r.id == conv) {
                    r.last = text;
                    r.ts = timestamp_ms;
                }
                st.all.sort_by(|a, b| b.ts.cmp(&a.ts));
                refresh(st);
            }
            Event::PreviewsDone => ui.set_status("Sincronizando…".into()),
            Event::Account { number, uuid, name, about } => {
                st.own = uuid;
                let p = ui.global::<Prefs>();
                p.set_account_number(number.into());
                p.set_profile_name(name.into());
                p.set_profile_about(about.into());
            }
            Event::History { conv, messages } => {
                if conv == st.selected {
                    st.cur = messages;
                    rebuild_msgs(st);
                }
            }
            Event::Reaction(r) => {
                if r.conv == st.selected {
                    if let Some(m) = st.cur.iter_mut().find(|m| m.id == r.target_id) {
                        apply_reaction(m, &r);
                        rebuild_msgs(st);
                    }
                }
            }
            Event::Deleted { conv, id } => {
                if conv == st.selected {
                    st.cur.retain(|m| m.id != id);
                    rebuild_msgs(st);
                }
            }
            Event::Message(m) => {
                let open = m.conv == st.selected;
                let incoming = !m.outgoing;
                if open {
                    st.cur.push(m.clone());
                    rebuild_msgs(st);
                }
                let preview = if m.text.is_empty() { "📷 Foto".to_string() } else { m.text.clone() };
                touch(st, &m.conv, &preview, m.timestamp_ms, incoming && !open);
                if incoming && m.kind == MsgKind::Text {
                    if open && focused {
                        if st.settings.read_receipts {
                            receipts = vec![(m.author.clone(), vec![m.id])];
                            send_receipts = true;
                        }
                    } else {
                        st.pending_read.entry(m.conv.clone()).or_default().push((m.author.clone(), m.id));
                    }
                    if st.settings.notifications && (!open || !focused) {
                        let title = title_of(st, &m.conv);
                        let (t, b) = match st.settings.notify_content {
                            0 => (title, preview),
                            1 => (title, "Mensaje nuevo".to_string()),
                            _ => ("Rustsignal".to_string(), "Mensaje nuevo".to_string()),
                        };
                        notify(t, b);
                    }
                }
                refresh(st);
            }
            Event::IncomingCall { conv } => {
                if st.settings.notifications && st.settings.notify_calls {
                    let title = if st.settings.notify_content == 2 { "Rustsignal".to_string() } else { title_of(st, &conv) };
                    notify(title, "Llamada entrante".into());
                }
            }
            Event::Call { conv, phase } => {
                let name = title_of(st, &conv);
                match phase {
                    CallPhase::Incoming => {
                        ui.set_call_phase(1);
                        ui.set_call_name(name.clone().into());
                        ui.set_call_muted(false);
                        if st.settings.notifications && st.settings.notify_calls {
                            let who = if st.settings.notify_content == 2 { "Rustsignal".to_string() } else { name };
                            notify(who, "Llamada entrante".into());
                        }
                    }
                    CallPhase::Outgoing | CallPhase::Ringing => {
                        ui.set_call_phase(2);
                        ui.set_call_name(name.into());
                        ui.set_call_muted(false);
                    }
                    CallPhase::Connecting => ui.set_call_phase(3),
                    CallPhase::Connected => {
                        ui.set_call_secs(0);
                        ui.set_call_phase(4);
                    }
                    CallPhase::Ended(reason) => {
                        ui.set_call_phase(0);
                        if reason != "Concluded" {
                            ui.set_status(format!("Llamada terminada: {reason}").into());
                        }
                    }
                }
            }
            Event::Synced => {
                ui.set_linked(true);
                ui.set_status("Conectado".into());
            }
            Event::AskSync => ui.set_sync_phase(1),
            Event::SyncDone(None) => {
                ui.set_sync_phase(0);
                ui.set_status("Datos sincronizados".into());
            }
            Event::SyncDone(Some(e)) => {
                ui.set_sync_error(e.into());
                ui.set_sync_phase(3);
            }
            Event::Error(e) => ui.set_status(e.into()),
            Event::Image { .. } | Event::Avatar { .. } => {}
        },
    });
    if send_receipts {
        // (el Handle vive en main; reenviamos por el canal global)
        RECEIPTS.with(|r| {
            if let Some(h) = r.borrow().as_ref() {
                h.send(Command::SendRead { receipts });
            }
        });
    }
    with_state(|st| set_header(&ui, st));
}

thread_local! {
    static RECEIPTS: RefCell<Option<Handle>> = const { RefCell::new(None) };
}

fn title_of(st: &State, conv: &str) -> String {
    st.all.iter().find(|r| r.id == conv).map(|r| r.title.clone()).unwrap_or_else(|| "Signal".into())
}

/// Actualiza la fila de una conversación y la sube al principio (la crea si no existe).
fn touch(st: &mut State, conv: &str, text: &str, ts: u64, unread: bool) {
    let pos = st.all.iter().position(|r| r.id == conv);
    let mut row = match pos {
        Some(i) => st.all.remove(i),
        None => Row {
            id: conv.to_string(),
            title: "Conversación nueva".into(),
            last: String::new(),
            ts: 0,
            unread: 0,
            is_group: conv.starts_with("g:"),
        },
    };
    row.last = text.to_string();
    row.ts = ts;
    if unread {
        row.unread += 1;
    }
    st.all.insert(0, row);
}

fn refresh(st: &State) {
    let f = st.filter.to_lowercase();
    let rows: Vec<Conv> = st
        .all
        .iter()
        // Solo conversaciones con mensajes (como Signal), más la abierta.
        .filter(|r| r.ts > 0 || r.id == st.selected)
        .filter(|r| f.is_empty() || r.title.to_lowercase().contains(&f))
        .map(|r| to_conv(r, st.avatars.get(&r.id)))
        .collect();
    st.convs.set_vec(rows);
}

fn set_header(ui: &App, st: &State) {
    if let Some(r) = st.all.iter().find(|r| r.id == st.selected) {
        ui.set_sel_title(r.title.clone().into());
        ui.set_sel_initial(initial(&r.title).into());
        ui.set_sel_tint(tint(&r.title));
        match st.avatars.get(&r.id) {
            Some(img) => {
                ui.set_sel_avatar(img.clone());
                ui.set_sel_has_avatar(true);
            }
            None => ui.set_sel_has_avatar(false),
        }
    }
}

fn to_conv(r: &Row, avatar: Option<&Image>) -> Conv {
    Conv {
        id: r.id.clone().into(),
        title: r.title.clone().into(),
        last: r.last.clone().into(),
        time: if r.ts == 0 { String::new() } else { fmt_list_time(r.ts) }.into(),
        unread: r.unread,
        is_group: r.is_group,
        tint: tint(&r.title),
        initial: initial(&r.title).into(),
        avatar: avatar.cloned().unwrap_or_default(),
        has_avatar: avatar.is_some(),
    }
}

fn initial(title: &str) -> String {
    title.chars().find(|c| c.is_alphanumeric()).map(|c| c.to_uppercase().to_string()).unwrap_or_else(|| "#".into())
}

fn tint(title: &str) -> Color {
    let h = title.bytes().fold(0u32, |a, b| a.wrapping_mul(31).wrapping_add(b as u32));
    let (r, g, b) = ACCENTS[(h % 8) as usize];
    Color::from_rgb_u8(r, g, b)
}

fn rebuild_msgs(st: &State) {
    let rows: Vec<Msg> = st.cur.iter().map(|m| to_msg(st, m)).collect();
    st.msgs.set_vec(rows);
}

fn to_msg(st: &State, m: &ChatMessage) -> Msg {
    // Agrupa las reacciones por emoji manteniendo el orden de aparición.
    let mut groups: Vec<Reac> = Vec::new();
    for (who, emoji) in &m.reactions {
        let mine = *who == st.own;
        match groups.iter_mut().find(|g| g.emoji.as_str() == emoji) {
            Some(g) => {
                g.count += 1;
                g.mine |= mine;
            }
            None => groups.push(Reac { emoji: emoji.clone().into(), count: 1, mine }),
        }
    }
    Msg {
        id: m.id.to_string().into(),
        author: m.author.clone().into(),
        text: m.text.clone().into(),
        outgoing: m.outgoing,
        time: fmt_time(m.timestamp_ms).into(),
        kind: match m.kind {
            MsgKind::Text => 0,
            MsgKind::Call { missed: false } => 1,
            MsgKind::Call { missed: true } => 2,
        },
        image: st.images.get(&m.id).cloned().unwrap_or_default(),
        has_image: m.has_image,
        reactions: ModelRc::new(VecModel::from(groups)),
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

fn local(ms: u64) -> Option<DateTime<Local>> {
    DateTime::from_timestamp_millis(ms as i64).map(|d| d.with_timezone(&Local))
}

fn fmt_time(ms: u64) -> String {
    local(ms).map(|d| d.format("%H:%M").to_string()).unwrap_or_default()
}

/// Hoy: hora. Otro día: dd/mm.
fn fmt_list_time(ms: u64) -> String {
    match local(ms) {
        Some(d) if d.date_naive() == Local::now().date_naive() => d.format("%H:%M").to_string(),
        Some(d) => d.format("%d/%m").to_string(),
        None => String::new(),
    }
}

fn notify(title: String, body: String) {
    // D-Bus puede tardar: nunca en el hilo de la UI.
    std::thread::spawn(move || {
        if let Err(e) = notify_rust::Notification::new().summary(&title).body(&body).appname("Rustsignal").show() {
            tracing::warn!(%e, "no se pudo mostrar la notificación");
        }
    });
}

fn load_demo(ui: &App) {
    let now = now_ms();
    let msg = |id: u64, text: &str, outgoing: bool, ago_min: u64, kind: MsgKind, reactions: Vec<(String, String)>| ChatMessage {
        conv: "u:1".into(),
        text: text.into(),
        outgoing,
        timestamp_ms: now - ago_min * 60_000,
        kind,
        id,
        author: if outgoing { "me".into() } else { "them".into() },
        has_image: false,
        reactions,
    };
    let weak = ui.as_weak();
    with_state(|st| st.own = "me".into());
    apply(weak.clone(), Ui::Core(Event::Conversations(vec![
        ConvSummary { id: "u:1".into(), title: "beibi".into(), is_group: false },
        ConvSummary { id: "u:2".into(), title: "Miriam Esteve".into(), is_group: false },
        ConvSummary { id: "g:3".into(), title: "Los viciados escucha".into(), is_group: true },
    ])));
    apply(weak.clone(), Ui::Core(Event::Preview { conv: "u:1".into(), text: "hola".into(), timestamp_ms: now }));
    apply(weak.clone(), Ui::Core(Event::Preview { conv: "u:2".into(), text: "Blanco".into(), timestamp_ms: now - 600_000 }));
    apply(weak.clone(), Ui::Core(Event::Preview { conv: "g:3".into(), text: "Duración de los mensajes: 1 semana".into(), timestamp_ms: now - 86_400_000 * 3 }));
    apply(weak.clone(), Ui::Core(Event::PreviewsDone));
    ui.set_selected("u:1".into());
    with_state(|st| {
        st.selected = "u:1".into();
        refresh(st);
        set_header(ui, st);
    });
    apply(weak, Ui::Core(Event::History {
        conv: "u:1".into(),
        messages: vec![
            msg(1, "a bueno", false, 90, MsgKind::Text, vec![("me".into(), "👍".into())]),
            msg(2, "llamame", true, 80, MsgKind::Text, vec![("them".into(), "😂".into()), ("x".into(), "😂".into())]),
            msg(3, "mensaje largo para ver cómo se parte el texto en varias líneas dentro de la burbuja", true, 79, MsgKind::Text, vec![]),
            msg(4, "Llamada entrante", false, 78, MsgKind::Call { missed: false }, vec![]),
            msg(5, "Llamada no atendida", false, 60, MsgKind::Call { missed: true }, vec![]),
            msg(6, "hola", true, 0, MsgKind::Text, vec![]),
        ],
    }));
}

fn make_qr(data: &str) -> Image {
    let code = qrcode::QrCode::new(data.as_bytes()).expect("qr");
    let w = code.width();
    let scale = 8usize;
    let quiet = 4usize;
    let side = (w + quiet * 2) * scale;
    let mut buf = SharedPixelBuffer::<Rgba8Pixel>::new(side as u32, side as u32);
    let px = buf.make_mut_slice();
    px.fill(Rgba8Pixel { r: 255, g: 255, b: 255, a: 255 });
    let colors = code.to_colors();
    for y in 0..w {
        for x in 0..w {
            if colors[y * w + x] == qrcode::Color::Dark {
                for dy in 0..scale {
                    for dx in 0..scale {
                        let i = ((y + quiet) * scale + dy) * side + (x + quiet) * scale + dx;
                        px[i] = Rgba8Pixel { r: 0, g: 0, b: 0, a: 255 };
                    }
                }
            }
        }
    }
    Image::from_rgba8(buf)
}
