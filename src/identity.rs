//! Stable Discord-user attribution for transport packets.
//!
//! Packets are journalled by SSRC, but routine tracks are keyed by Discord
//! user ID. Attribution never guesses: a packet without positive mapping
//! evidence is held until a later mapping for its SSRC is journalled, and
//! remains explicitly unattributed if none ever arrives.
//!
//! The resolver consumes events and packets in one canonical order (see
//! `reconstruction::JournalCursor`), so live recording and offline replay of
//! the same journals reach identical decisions.

use std::collections::{BTreeMap, HashMap};

use anyhow::{Result, anyhow, bail};

use crate::session::{EVENT_FORMAT_VERSION, LEGACY_EVENT_FORMAT_VERSION, SessionEvent};

/// Gateway departure can lead the voice transport by a few frames. Packets on
/// a positively mapped SSRC arriving within this interval of the disconnect
/// remain with the departed user.
pub(crate) const POST_DISCONNECT_GRACE_NANOS: u64 = 100_000_000;

#[derive(Clone, Debug, Eq, PartialEq)]
/// Discord naming evidence observed from the gateway.
pub(crate) struct UserIdentity {
    pub(crate) discord_user_id: u64,
    pub(crate) server_display_name: Option<String>,
    pub(crate) global_display_name: Option<String>,
    pub(crate) username: String,
}

impl UserIdentity {
    /// Apply the observed Discord-name fallback without participant metadata.
    pub(crate) fn display_name(&self) -> Option<&str> {
        self.server_display_name
            .as_deref()
            .filter(|name| !name.trim().is_empty())
            .or_else(|| {
                self.global_display_name
                    .as_deref()
                    .filter(|name| !name.trim().is_empty())
            })
            .or_else(|| (!self.username.trim().is_empty()).then_some(self.username.as_str()))
    }
}

#[derive(Clone, Copy)]
struct RetiredMapping {
    discord_user_id: u64,
    expires_at_nanos: u64,
}

/// Streaming SSRC-to-user attribution over identity events.
pub(crate) struct PacketAttribution<T> {
    current: HashMap<u32, u64>,
    retired: HashMap<u32, RetiredMapping>,
    held: BTreeMap<u32, Vec<T>>,
    display_names: HashMap<u64, String>,
}

impl<T> Default for PacketAttribution<T> {
    fn default() -> Self {
        Self {
            current: HashMap::new(),
            retired: HashMap::new(),
            held: BTreeMap::new(),
            display_names: HashMap::new(),
        }
    }
}

impl<T> PacketAttribution<T> {
    pub(crate) fn current_owner(&self, ssrc: u32) -> Option<u64> {
        self.current.get(&ssrc).copied()
    }

    /// Apply one identity event. Packets held for a newly mapped SSRC are
    /// returned in their original order with their now-known owner.
    pub(crate) fn observe_event(&mut self, event: &SessionEvent) -> Result<Vec<(u64, T)>> {
        match event {
            SessionEvent::SpeakerMapping {
                format,
                ssrc,
                user_id,
                ..
            } => {
                if !matches!(*format, LEGACY_EVENT_FORMAT_VERSION | EVENT_FORMAT_VERSION) {
                    bail!("unsupported speaker-mapping event format {format}");
                }
                // `None` is not positive attribution evidence.
                let Some(user_id) = user_id else {
                    return Ok(Vec::new());
                };
                let user_id = parse_user_id(user_id)?;
                // Positive evidence supersedes any bounded post-disconnect
                // attribution and becomes the owner of pending packets.
                self.retired.remove(ssrc);
                self.current.insert(*ssrc, user_id);
                Ok(self
                    .held
                    .remove(ssrc)
                    .unwrap_or_default()
                    .into_iter()
                    .map(|item| (user_id, item))
                    .collect())
            }
            SessionEvent::UserDisconnected {
                format,
                elapsed_nanos,
                user_id,
            } => {
                require_current_format(*format)?;
                let user_id = parse_user_id(user_id)?;
                let expires_at_nanos = elapsed_nanos.saturating_add(POST_DISCONNECT_GRACE_NANOS);
                let ssrcs = self
                    .current
                    .iter()
                    .filter_map(|(ssrc, owner)| (*owner == user_id).then_some(*ssrc))
                    .collect::<Vec<_>>();
                for ssrc in ssrcs {
                    self.current.remove(&ssrc);
                    self.retired.insert(
                        ssrc,
                        RetiredMapping {
                            discord_user_id: user_id,
                            expires_at_nanos,
                        },
                    );
                }
                Ok(Vec::new())
            }
            SessionEvent::UserIdentity {
                format,
                user_id,
                server_display_name,
                global_display_name,
                username,
                ..
            } => {
                require_current_format(*format)?;
                let discord_user_id = parse_user_id(user_id)?;
                let identity = UserIdentity {
                    discord_user_id,
                    server_display_name: server_display_name.clone(),
                    global_display_name: global_display_name.clone(),
                    username: username.clone(),
                };
                self.display_names.insert(
                    discord_user_id,
                    identity
                        .display_name()
                        .map_or_else(|| user_id.clone(), str::to_owned),
                );
                Ok(Vec::new())
            }
            // Evidence from the retired playout router about discarded PCM.
            // The packets themselves remain in the journal and are attributed
            // by mapping evidence like any other packet.
            SessionEvent::UnresolvedSsrcAbandoned { format, .. } => {
                require_current_format(*format)?;
                Ok(Vec::new())
            }
        }
    }

    /// Attribute a packet now, or hold it until mapping evidence arrives.
    pub(crate) fn attribute(&mut self, ssrc: u32, arrival_nanos: u64, item: T) -> Option<(u64, T)> {
        if let Some(owner) = self.current.get(&ssrc) {
            return Some((*owner, item));
        }
        if let Some(retired) = self.retired.get(&ssrc) {
            if arrival_nanos < retired.expires_at_nanos {
                return Some((retired.discord_user_id, item));
            }
        }
        // Never mapped, or the departed owner's grace has expired: only a
        // later positive mapping can identify this audio.
        self.held.entry(ssrc).or_default().push(item);
        None
    }

    pub(crate) fn display_name(&self, discord_user_id: u64) -> String {
        self.display_names
            .get(&discord_user_id)
            .cloned()
            .unwrap_or_else(|| discord_user_id.to_string())
    }

    /// Packets which never received positive attribution, by SSRC.
    pub(crate) fn into_unattributed(self) -> BTreeMap<u32, Vec<T>> {
        self.held
    }
}

fn require_current_format(format: u16) -> Result<()> {
    if format != EVENT_FORMAT_VERSION {
        bail!("unsupported event format {format}");
    }
    Ok(())
}

fn parse_user_id(value: &str) -> Result<u64> {
    value
        .parse::<u64>()
        .ok()
        .filter(|user_id| *user_id != 0)
        .ok_or_else(|| anyhow!("invalid Discord user ID {value:?} in event journal"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mapping(ssrc: u32, user: u64) -> SessionEvent {
        SessionEvent::speaker_mapping(0, ssrc, Some(user.to_string()), 1)
    }

    #[test]
    fn display_name_uses_approved_fallback_order() {
        let cases = [
            (Some("Server"), Some("Global"), "username", "Server"),
            (None, Some("Global"), "username", "Global"),
            (None, None, "username", "username"),
        ];
        for (server, global, username, expected) in cases {
            let identity = UserIdentity {
                discord_user_id: 11,
                server_display_name: server.map(str::to_owned),
                global_display_name: global.map(str::to_owned),
                username: username.to_owned(),
            };
            assert_eq!(identity.display_name(), Some(expected));
        }
        assert_eq!(PacketAttribution::<()>::default().display_name(11), "11");
    }

    #[test]
    fn packets_before_mapping_are_held_then_released_in_order() {
        let mut attribution = PacketAttribution::default();
        assert!(attribution.attribute(100, 10, "a").is_none());
        assert!(attribution.attribute(100, 20, "b").is_none());

        let released = attribution.observe_event(&mapping(100, 11)).unwrap();

        assert_eq!(released, [(11, "a"), (11, "b")]);
        assert_eq!(attribution.attribute(100, 30, "c"), Some((11, "c")));
        assert!(attribution.into_unattributed().is_empty());
    }

    #[test]
    fn disconnect_grace_bounds_the_departed_owner() {
        let mut attribution = PacketAttribution::default();
        attribution.observe_event(&mapping(100, 11)).unwrap();
        attribution
            .observe_event(&SessionEvent::user_disconnected(1_000, "11".to_owned()))
            .unwrap();

        assert_eq!(
            attribution.attribute(100, 1_000 + POST_DISCONNECT_GRACE_NANOS - 1, 1),
            Some((11, 1))
        );
        assert!(
            attribution
                .attribute(100, 1_000 + POST_DISCONNECT_GRACE_NANOS, 2)
                .is_none()
        );
        // A replacement owner receives audio held after the grace expired.
        assert_eq!(
            attribution.observe_event(&mapping(100, 22)).unwrap(),
            [(22, 2)]
        );
    }

    #[test]
    fn reconnect_on_a_new_ssrc_keeps_the_same_user() {
        let mut attribution = PacketAttribution::default();
        attribution.observe_event(&mapping(100, 11)).unwrap();
        attribution
            .observe_event(&SessionEvent::user_disconnected(0, "11".to_owned()))
            .unwrap();
        attribution.observe_event(&mapping(200, 11)).unwrap();

        assert_eq!(
            attribution.attribute(200, POST_DISCONNECT_GRACE_NANOS * 10, ()),
            Some((11, ()))
        );
    }

    #[test]
    fn never_mapped_ssrc_remains_explicitly_unattributed() {
        let mut attribution = PacketAttribution::default();
        attribution.observe_event(&mapping(100, 11)).unwrap();
        assert!(attribution.attribute(999, 0, 1).is_none());

        let unattributed = attribution.into_unattributed();

        assert_eq!(unattributed.get(&999).map(Vec::len), Some(1));
    }

    #[test]
    fn mapping_without_a_user_is_not_positive_evidence() {
        let mut attribution = PacketAttribution::default();
        attribution
            .observe_event(&SessionEvent::speaker_mapping(0, 100, None, 1))
            .unwrap();
        assert!(attribution.attribute(100, 0, ()).is_none());
    }
}
