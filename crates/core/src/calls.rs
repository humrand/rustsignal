//! Llamadas de voz 1:1 con RingRTC (feature `calls`). Sin la feature, `CallEngine` es un
//! sustituto que siempre falla al crearse, para que el resto del código no cambie.

use presage::libsignal_service::proto::CallMessage;

use crate::Event;

/// Fase de una llamada, tal como la ve la UI.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CallPhase {
    Incoming,
    Outgoing,
    Ringing,
    Connecting,
    Connected,
    Ended(String),
}

/// Lo que el motor pide al backend que haga.
pub enum CallAction {
    /// Enviar este mensaje de señalización al par; después llamar a `message_sent`.
    Send { peer: String, msg: CallMessage, call_id: u64 },
    Ui(Event),
}

#[cfg(feature = "calls")]
pub use real::{CallEngine, CallSignal};
#[cfg(not(feature = "calls"))]
pub use stub::{CallEngine, CallSignal};

#[cfg(not(feature = "calls"))]
mod stub {
    use presage::libsignal_service::{prelude::Uuid, proto::CallMessage};
    use tokio::sync::mpsc::UnboundedReceiver;

    use super::CallAction;

    pub enum CallSignal {}

    pub struct CallEngine;

    #[allow(unused)]
    impl CallEngine {
        pub fn new(_device_id: u32, _own: Uuid) -> anyhow::Result<(Self, UnboundedReceiver<CallSignal>)> {
            anyhow::bail!("este build no incluye RingRTC (compila con --features calls)")
        }
        pub fn start_call(&mut self, _peer: &str) -> anyhow::Result<u64> { anyhow::bail!("sin RingRTC") }
        pub fn process(&mut self, _sig: CallSignal) -> Vec<CallAction> { vec![] }
        pub fn receive(&mut self, _sender: &str, _device: u32, _cm: &CallMessage, _age: u64, _local: Vec<u8>, _remote: Vec<u8>) {}
        pub fn message_sent(&mut self, _call_id: u64, _ok: bool) {}
        pub fn accept(&mut self) {}
        pub fn hangup(&mut self) {}
        pub fn set_muted(&mut self, _muted: bool) {}
        pub fn set_relays(&mut self, _relays: Vec<presage::libsignal_service::websocket::calling::TurnServer>) {}
    }
}

#[cfg(feature = "calls")]
mod real {
    use std::collections::{HashMap, HashSet};
    use std::time::Duration;

    use presage::libsignal_service::{
        prelude::Uuid,
        proto::{call_message as cm_proto, CallMessage},
        websocket::calling::TurnServer,
    };
    use ringrtc::{
        common::{CallConfig, CallId, CallMediaType, DeviceId, Result as RtcResult},
        core::{
            call_manager::CallManager,
            endpoint::{IceConfig, LocalMedia},
            group_call::{GroupId, SignalingMessageUrgency},
            signaling,
        },
        lite::{http, sfu::UserId},
        native::{
            CallState, CallStateHandler, GroupUpdate, GroupUpdateHandler, NativeCallContext, NativePlatform,
            SignalingSender,
        },
        webrtc::{
            media::{AudioTrack, VideoSource, VideoTrack},
            peer_connection::AudioLevel,
            peer_connection_factory::{self as pcf, IceServer, IceServers, PeerConnectionFactory},
            peer_connection_observer::NetworkRoute,
        },
    };
    use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

    use super::{CallAction, CallPhase};
    use crate::Event;

    /// Mensajes que RingRTC emite desde sus hilos internos hacia el backend.
    pub enum CallSignal {
        Signaling { peer: String, device: Option<u32>, call_id: u64, msg: signaling::Message },
        State { peer: String, call_id: u64, phase: CallPhase },
    }

    #[derive(Clone)]
    struct Bridge {
        tx: UnboundedSender<CallSignal>,
    }

    impl SignalingSender for Bridge {
        fn send_signaling(
            &self,
            recipient_id: &str,
            call_id: CallId,
            receiver_device_id: Option<DeviceId>,
            message: signaling::Message,
        ) -> RtcResult<()> {
            let _ = self.tx.send(CallSignal::Signaling {
                peer: recipient_id.to_string(),
                device: receiver_device_id.map(|d| d as u32),
                call_id: call_id.as_u64(),
                msg: message,
            });
            Ok(())
        }
        // Llamadas de grupo: no soportadas.
        fn send_call_message(&self, _r: UserId, _m: Vec<u8>, _u: SignalingMessageUrgency) -> RtcResult<()> { Ok(()) }
        fn send_call_message_to_group(
            &self,
            _g: GroupId,
            _m: Vec<u8>,
            _u: SignalingMessageUrgency,
            _o: HashSet<UserId>,
        ) -> RtcResult<()> {
            Ok(())
        }
        fn send_call_message_to_adhoc_group(
            &self,
            _m: Vec<u8>,
            _u: SignalingMessageUrgency,
            _e: u64,
            _r: HashMap<UserId, Vec<u8>>,
        ) -> RtcResult<()> {
            Ok(())
        }
    }

    impl CallStateHandler for Bridge {
        fn handle_call_state(&self, remote_peer_id: &str, call_id: CallId, state: CallState) -> RtcResult<()> {
            let phase = match state {
                CallState::Incoming(_) => CallPhase::Incoming,
                CallState::Outgoing(_) => CallPhase::Outgoing,
                CallState::Ringing => CallPhase::Ringing,
                CallState::Connecting => CallPhase::Connecting,
                CallState::Connected => CallPhase::Connected,
                CallState::Ended(reason, _) => CallPhase::Ended(format!("{reason:?}")),
                CallState::Rejected(_) => CallPhase::Ended("Rejected".into()),
                CallState::Concluded => CallPhase::Ended("Concluded".into()),
            };
            let _ = self.tx.send(CallSignal::State { peer: remote_peer_id.to_string(), call_id: call_id.as_u64(), phase });
            Ok(())
        }
        fn handle_remote_audio_state(&self, _p: &str, _e: bool) -> RtcResult<()> { Ok(()) }
        fn handle_remote_video_state(&self, _p: &str, _e: bool) -> RtcResult<()> { Ok(()) }
        fn handle_remote_sharing_screen(&self, _p: &str, _e: bool) -> RtcResult<()> { Ok(()) }
        fn handle_network_route(&self, _p: &str, _r: NetworkRoute) -> RtcResult<()> { Ok(()) }
        fn handle_audio_levels(&self, _p: &str, _c: AudioLevel, _r: AudioLevel) -> RtcResult<()> { Ok(()) }
        fn handle_low_bandwidth_for_video(&self, _p: &str, _r: bool) -> RtcResult<()> { Ok(()) }
    }

    impl GroupUpdateHandler for Bridge {
        fn handle_group_update(&self, _u: GroupUpdate) -> RtcResult<()> { Ok(()) }
    }

    /// Las peticiones HTTP solo las usan las llamadas de grupo.
    struct NoHttp;
    impl http::Delegate for NoHttp {
        fn send_request(&self, _request_id: u32, _request: http::Request) {}
    }

    pub struct CallEngine {
        cm: CallManager<NativePlatform>,
        audio: AudioTrack,
        video: VideoTrack,
        _video_source: VideoSource,
        local_device_id: u32,
        active: Option<CallId>,
        factory: PeerConnectionFactory,
        relays: Vec<TurnServer>,
    }

    impl CallEngine {
        pub fn new(local_device_id: u32, own: Uuid) -> anyhow::Result<(Self, UnboundedReceiver<CallSignal>)> {
            let (tx, rx) = unbounded_channel();
            let factory = PeerConnectionFactory::new(&pcf::AudioConfig::default(), false, "", None)?;
            let audio = factory.create_outgoing_audio_track()?;
            audio.set_enabled(false);
            let video_source = factory.create_outgoing_video_source()?;
            let video = factory.create_outgoing_video_track(&video_source)?;
            video.set_enabled(false);

            let bridge = Bridge { tx };
            let platform = NativePlatform::new(
                Box::new(bridge.clone()),
                false, // esperamos `message_sent` de la app
                Box::new(bridge.clone()),
                Box::new(bridge),
            );
            let mut cm = CallManager::new(platform, http::DelegatingClient::new(NoHttp), factory.clone(), None)?;
            cm.set_self_uuid(own.as_bytes().to_vec())?;
            Ok((Self { cm, audio, video, _video_source: video_source, local_device_id, active: None, factory, relays: vec![] }, rx))
        }

        pub fn start_call(&mut self, peer: &str) -> anyhow::Result<u64> {
            let call_id = CallId::random();
            self.cm.create_outgoing_call(peer.to_string(), call_id, CallMediaType::Audio, self.local_device_id);
            self.active = Some(call_id);
            self.audio.set_enabled(true);
            Ok(call_id.as_u64())
        }

        pub fn set_relays(&mut self, relays: Vec<TurnServer>) {
            self.relays = relays;
        }

        /// RingRTC no abre el audio si no se le indica qué dispositivos usar.
        /// El primero de cada lista es el predeterminado del sistema.
        fn select_audio_devices(&mut self) {
            match self.factory.get_audio_recording_devices() {
                Ok(list) => match list.list.first() {
                    Some(d) => {
                        if let Err(e) = self.factory.set_audio_recording_device_by_id(&d.unique_id, 0) {
                            tracing::warn!(%e, "no se pudo elegir el micrófono");
                        }
                    }
                    None => tracing::warn!("no hay ningún micrófono"),
                },
                Err(e) => tracing::warn!(%e, "no se pudieron listar los micrófonos"),
            }
            match self.factory.get_audio_playout_devices() {
                Ok(list) => match list.list.first() {
                    Some(d) => {
                        if let Err(e) = self.factory.set_audio_playout_device_by_id(&d.unique_id, 0) {
                            tracing::warn!(%e, "no se pudo elegir el altavoz");
                        }
                    }
                    None => tracing::warn!("no hay ningún altavoz"),
                },
                Err(e) => tracing::warn!(%e, "no se pudieron listar los altavoces"),
            }
        }

        fn proceed(&mut self, call_id: CallId) {
            let local_media = LocalMedia {
                outgoing_audio_track: self.audio.clone(),
                outgoing_video_track: Some(self.video.clone()),
            };
            self.select_audio_devices();
            let mut servers = Vec::new();
            for r in &self.relays {
                let host = r.hostname.clone().unwrap_or_default();
                for (hostname, urls) in [(host, &r.urls_with_ips), (String::new(), &r.urls)] {
                    if !urls.is_empty() {
                        servers.push(IceServer::new(r.username.clone(), r.password.clone(), hostname, urls.clone()));
                    }
                }
            }
            if servers.is_empty() {
                tracing::warn!("sin relés de Signal: se usa solo STUN");
                servers.push(IceServer::new(
                    String::new(),
                    String::new(),
                    String::new(),
                    vec!["stun:stun.l.google.com:19302".to_string()],
                ));
            }
            let ice_config = IceConfig { hide_ip: false, ice_servers: IceServers::new(servers) };
            let _ = self.cm.proceed(
                call_id,
                NativeCallContext,
                CallConfig::default(),
                Some(Duration::from_millis(0)).filter(|d| !d.is_zero()),
                local_media,
                ice_config,
                None,
            );
        }

        /// Procesa lo que RingRTC emite: señalización saliente y cambios de estado.
        pub fn process(&mut self, sig: CallSignal) -> Vec<CallAction> {
            match sig {
                CallSignal::Signaling { peer, device, call_id, msg } => {
                    vec![CallAction::Send { peer, msg: to_call_message(call_id, device, msg), call_id }]
                }
                CallSignal::State { peer, call_id, phase } => {
                    let id = CallId::new(call_id);
                    tracing::info!(?phase, "estado de la llamada");
                    match &phase {
                        CallPhase::Incoming => {
                            self.active = Some(id);
                            self.proceed(id);
                        }
                        CallPhase::Outgoing => self.proceed(id),
                        CallPhase::Ended(r) if r == "Concluded" => {
                            let _ = self.cm.drop_call(id);
                            self.active = None;
                            self.audio.set_enabled(false);
                        }
                        _ => {}
                    }
                    vec![CallAction::Ui(Event::Call { conv: format!("u:{peer}"), phase })]
                }
            }
        }

        /// Un `CallMessage` recibido de otro dispositivo (oferta, respuesta, ICE, colgar, ocupado).
        pub fn receive(
            &mut self,
            sender: &str,
            sender_device: u32,
            cm: &CallMessage,
            age_secs: u64,
            local_identity: Vec<u8>,
            remote_identity: Vec<u8>,
        ) {
            let peer = sender.to_string();
            if let Some(o) = &cm.offer {
                let media = if o.r#type == Some(1) { CallMediaType::Video } else { CallMediaType::Audio };
                if let (Some(id), Some(opaque)) = (o.id, o.opaque.clone()) {
                    if let Ok(offer) = signaling::Offer::new(media, opaque) {
                        let _ = self.cm.received_offer(
                            peer.clone(),
                            CallId::new(id),
                            signaling::ReceivedOffer {
                                offer,
                                age: Duration::from_secs(age_secs),
                                sender_device_id: sender_device,
                                receiver_device_id: self.local_device_id,
                                sender_identity_key: remote_identity.clone(),
                                receiver_identity_key: local_identity.clone(),
                            },
                        );
                    }
                }
            }
            if let Some(a) = &cm.answer {
                if let (Some(id), Some(opaque)) = (a.id, a.opaque.clone()) {
                    if let Ok(answer) = signaling::Answer::new(opaque) {
                        let _ = self.cm.received_answer(
                            peer.clone(),
                            CallId::new(id),
                            signaling::ReceivedAnswer {
                                answer,
                                sender_device_id: sender_device,
                                sender_identity_key: remote_identity.clone(),
                                receiver_identity_key: local_identity.clone(),
                            },
                        );
                    }
                }
            }
            // Los candidatos ICE llegan agrupados por llamada.
            let mut by_call: HashMap<u64, Vec<signaling::IceCandidate>> = HashMap::new();
            for u in &cm.ice_update {
                if let (Some(id), Some(opaque)) = (u.id, u.opaque.clone()) {
                    by_call.entry(id).or_default().push(signaling::IceCandidate::new(opaque));
                }
            }
            for (id, candidates) in by_call {
                let _ = self.cm.received_ice(
                    peer.clone(),
                    CallId::new(id),
                    signaling::ReceivedIce { ice: signaling::Ice { candidates }, sender_device_id: sender_device },
                );
            }
            if let Some(h) = &cm.hangup {
                if let Some(id) = h.id {
                    let ty = signaling::HangupType::from_i32(h.r#type.unwrap_or(0)).unwrap_or(signaling::HangupType::Normal);
                    let hangup = signaling::Hangup::from_type_and_device_id(ty, h.device_id.unwrap_or(0));
                    let _ = self.cm.received_hangup(
                        peer.clone(),
                        CallId::new(id),
                        signaling::ReceivedHangup { hangup, sender_device_id: sender_device },
                    );
                }
            }
            if let Some(b) = &cm.busy {
                if let Some(id) = b.id {
                    let _ = self.cm.received_busy(peer, CallId::new(id), signaling::ReceivedBusy { sender_device_id: sender_device });
                }
            }
        }

        pub fn message_sent(&mut self, call_id: u64, ok: bool) {
            let id = CallId::new(call_id);
            let _ = if ok { self.cm.message_sent(id) } else { self.cm.message_send_failure(id) };
        }

        pub fn accept(&mut self) {
            if let Some(id) = self.active {
                self.audio.set_enabled(true);
                let _ = self.cm.accept_call(id);
            }
        }

        pub fn hangup(&mut self) {
            let _ = self.cm.hangup();
        }

        pub fn set_muted(&mut self, muted: bool) {
            self.audio.set_enabled(!muted);
        }
    }

    fn to_call_message(call_id: u64, device: Option<u32>, msg: signaling::Message) -> CallMessage {
        let mut cm = CallMessage { destination_device_id: device, ..Default::default() };
        match msg {
            signaling::Message::Offer(o) => {
                cm.offer = Some(cm_proto::Offer {
                    id: Some(call_id),
                    r#type: Some(matches!(o.call_media_type, CallMediaType::Video) as i32),
                    opaque: Some(o.opaque),
                });
            }
            signaling::Message::Answer(a) => {
                cm.answer = Some(cm_proto::Answer { id: Some(call_id), opaque: Some(a.opaque) });
            }
            signaling::Message::Ice(ice) => {
                cm.ice_update = ice
                    .candidates
                    .into_iter()
                    .map(|c| cm_proto::IceUpdate { id: Some(call_id), opaque: Some(c.opaque), ..Default::default() })
                    .collect();
            }
            signaling::Message::Hangup(h) => {
                let (ty, dev) = h.to_type_and_device_id();
                cm.hangup = Some(cm_proto::Hangup {
                    id: Some(call_id),
                    r#type: Some(ty as i32),
                    device_id: dev,
                });
            }
            signaling::Message::Busy => {
                cm.busy = Some(cm_proto::Busy { id: Some(call_id) });
            }
        }
        cm
    }
}
