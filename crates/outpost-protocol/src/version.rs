use semver::Version;
use serde::{Deserialize, Serialize};

/// Current wire protocol version (SemVer).
pub const PROTOCOL_VERSION: &str = "1.0.0";

/// Binary application version from Cargo metadata.
pub const APP_VERSION: &str = env!("CARGO_PKG_VERSION");

pub fn protocol_version() -> Version {
    Version::parse(PROTOCOL_VERSION).expect("PROTOCOL_VERSION must be valid SemVer")
}

pub fn app_version() -> Version {
    Version::parse(APP_VERSION).expect("APP_VERSION must be valid SemVer")
}

/// Outpost SemVer compatibility rule:
/// - Hub and peer MUST share the same major version.
/// - Hub minor version MUST be >= peer minor version.
/// - Patch versions are always compatible.
pub fn is_protocol_compatible(hub: &Version, peer: &Version) -> bool {
    hub.major == peer.major && hub.minor >= peer.minor
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UpdateStatus {
    Current,
    OutdatedCompatible,
    Incompatible,
}

pub fn evaluate_peer_versions(
    hub_protocol: &Version,
    hub_app: &Version,
    peer_protocol: &Version,
    peer_app: &Version,
) -> UpdateStatus {
    if !is_protocol_compatible(hub_protocol, peer_protocol) {
        return UpdateStatus::Incompatible;
    }
    if peer_protocol < hub_protocol || peer_app < hub_app {
        UpdateStatus::OutdatedCompatible
    } else {
        UpdateStatus::Current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_protocol_compatibility() {
        let v100 = Version::parse("1.0.0").unwrap();
        let v101 = Version::parse("1.0.1").unwrap();
        let v110 = Version::parse("1.1.0").unwrap();
        let v200 = Version::parse("2.0.0").unwrap();

        assert!(is_protocol_compatible(&v100, &v100));
        assert!(is_protocol_compatible(&v100, &v101));
        assert!(is_protocol_compatible(&v110, &v100));
        assert!(!is_protocol_compatible(&v100, &v110));
        assert!(!is_protocol_compatible(&v200, &v100));
        assert!(!is_protocol_compatible(&v100, &v200));
    }

    #[test]
    fn test_evaluate_peer_versions() {
        let p10 = Version::parse("1.0.0").unwrap();
        let p11 = Version::parse("1.1.0").unwrap();
        let a01 = Version::parse("0.1.0").unwrap();
        let a02 = Version::parse("0.2.0").unwrap();

        assert_eq!(
            evaluate_peer_versions(&p10, &a01, &p10, &a01),
            UpdateStatus::Current
        );
        assert_eq!(
            evaluate_peer_versions(&p11, &a02, &p10, &a01),
            UpdateStatus::OutdatedCompatible
        );
        assert_eq!(
            evaluate_peer_versions(&p10, &a02, &p10, &a01),
            UpdateStatus::OutdatedCompatible
        );
        assert_eq!(
            evaluate_peer_versions(&p10, &a01, &p11, &a02),
            UpdateStatus::Incompatible
        );
    }
}
