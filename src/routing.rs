//! Engine routing guidance. Pure policy, deliberately separate from admission
//! and supervision: the scheduler never picks an engine, it runs what the
//! caller asked for. Chrome is the default for everything during the pilot.

use crate::protocol::Engine;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Workflow {
    /// Public pages, no login, read-only navigation + snapshot/text/DOM extraction.
    PublicRead,
    /// Anything whose result depends on rendering: screenshots, layout, visual checks.
    Visual,
    /// Logins, cookies, profiles, auth state.
    Authenticated,
    /// Clicking, typing, submitting forms, other site-mutating steps.
    Interactive,
    Unknown,
}

impl Workflow {
    pub const ALL: [(&'static str, Workflow); 5] = [
        ("public-read", Workflow::PublicRead),
        ("visual", Workflow::Visual),
        ("authenticated", Workflow::Authenticated),
        ("interactive", Workflow::Interactive),
        ("unknown", Workflow::Unknown),
    ];

    pub fn parse(s: &str) -> Option<Workflow> {
        Self::ALL.iter().find(|(n, _)| *n == s).map(|(_, w)| *w)
    }
}

pub struct Advice {
    pub engine: Engine,
    pub rationale: &'static str,
}

pub fn advise(w: Workflow, lightpanda_available: bool) -> Advice {
    match w {
        Workflow::PublicRead if lightpanda_available => Advice {
            engine: Engine::Lightpanda,
            rationale: "opt-in: Lightpanda handled open/snapshot/read/get/eval on the pilot probe pages. \
                        Treat each new site as unvalidated: check the output, and on missing or wrong \
                        content use `browserq fallback <job>` (allowed only while the session is read-only).",
        },
        Workflow::PublicRead => Advice {
            engine: Engine::Chrome,
            rationale: "Lightpanda is not configured on this daemon.",
        },
        Workflow::Visual => Advice {
            engine: Engine::Chrome,
            rationale: "rendering fidelity is required; Lightpanda is not a validated visual engine in this pilot.",
        },
        Workflow::Authenticated => Advice {
            engine: Engine::Chrome,
            rationale: "login workflows are not validated on Lightpanda. Import cookies with \
                        `browserq cookies import`; profiles and saved auth state are not supported.",
        },
        Workflow::Interactive => Advice {
            engine: Engine::Chrome,
            rationale: "mutating steps cannot be replayed on fallback, so start on the higher-fidelity engine.",
        },
        Workflow::Unknown => Advice {
            engine: Engine::Chrome,
            rationale: "Chrome is the pilot default.",
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_public_read_routes_to_lightpanda() {
        for (name, w) in Workflow::ALL {
            let a = advise(w, true);
            let expect = if w == Workflow::PublicRead {
                Engine::Lightpanda
            } else {
                Engine::Chrome
            };
            assert_eq!(a.engine, expect, "{name}");
        }
        assert_eq!(advise(Workflow::PublicRead, false).engine, Engine::Chrome);
    }
}
