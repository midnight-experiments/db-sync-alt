//! Profiles generated from the pinned Midnight node configuration files.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

pub const NODE_RELEASE: &str = "2.1.101";
pub const NODE_COMMIT: &str = "86774edf8cc76345a5c3a4221f3fe80c094b1c33";

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Profile {
    pub format: u32,
    pub network: String,
    pub node_release: String,
    pub cardano: Cardano,
    pub start: StartPosition,
    pub addresses: Addresses,
    /// Named input assets plus `bridge`, the token in shipped genesis storage.
    /// Genesis values do not assert a live chain's current runtime configuration.
    pub assets: Assets,
    pub provenance: Provenance,
}

/// The Cardano addresses the node reads, by role. Fields are declared in the
/// order of their names, so a profile serialises exactly as its generated JSON
/// and keeps its hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Addresses {
    pub council: String,
    pub ics: String,
    pub mapping: String,
    pub reserve: String,
    pub technical_committee: String,
}

impl Addresses {
    pub fn get(&self, role: AddressRole) -> &str {
        match role {
            AddressRole::Council => &self.council,
            AddressRole::Ics => &self.ics,
            AddressRole::Mapping => &self.mapping,
            AddressRole::Reserve => &self.reserve,
            AddressRole::TechnicalCommittee => &self.technical_committee,
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (AddressRole, &str)> {
        AddressRole::ALL
            .into_iter()
            .map(|role| (role, self.get(role)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AddressRole {
    Council,
    Ics,
    Mapping,
    Reserve,
    TechnicalCommittee,
}

impl AddressRole {
    pub const ALL: [Self; 5] = [
        Self::Council,
        Self::Ics,
        Self::Mapping,
        Self::Reserve,
        Self::TechnicalCommittee,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Council => "council",
            Self::Ics => "ics",
            Self::Mapping => "mapping",
            Self::Reserve => "reserve",
            Self::TechnicalCommittee => "technical_committee",
        }
    }
}

/// The tokens the node reads, by role, declared in the order of their names
/// like [`Addresses`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Assets {
    pub auth: Asset,
    pub bridge: Asset,
    pub cnight: Asset,
    pub council: Asset,
    pub ics: Asset,
    pub permissioned_candidates: Asset,
    pub reserve: Asset,
    pub technical_committee: Asset,
}

impl Assets {
    pub fn get(&self, role: AssetRole) -> &Asset {
        match role {
            AssetRole::Auth => &self.auth,
            AssetRole::Bridge => &self.bridge,
            AssetRole::Cnight => &self.cnight,
            AssetRole::Council => &self.council,
            AssetRole::Ics => &self.ics,
            AssetRole::PermissionedCandidates => &self.permissioned_candidates,
            AssetRole::Reserve => &self.reserve,
            AssetRole::TechnicalCommittee => &self.technical_committee,
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (AssetRole, &Asset)> {
        AssetRole::ALL
            .into_iter()
            .map(|role| (role, self.get(role)))
    }
}

/// Variants are declared in the order of their names, so `Ord` sorts roles as
/// their names sort.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AssetRole {
    Auth,
    Bridge,
    Cnight,
    Council,
    Ics,
    PermissionedCandidates,
    Reserve,
    TechnicalCommittee,
}

impl AssetRole {
    pub const ALL: [Self; 8] = [
        Self::Auth,
        Self::Bridge,
        Self::Cnight,
        Self::Council,
        Self::Ics,
        Self::PermissionedCandidates,
        Self::Reserve,
        Self::TechnicalCommittee,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Auth => "auth",
            Self::Bridge => "bridge",
            Self::Cnight => "cnight",
            Self::Council => "council",
            Self::Ics => "ics",
            Self::PermissionedCandidates => "permissioned_candidates",
            Self::Reserve => "reserve",
            Self::TechnicalCommittee => "technical_committee",
        }
    }
}

/// A governance body: its address and the policy of its token.
#[derive(Debug, Clone, Copy)]
pub struct Governance<'a> {
    pub name: &'static str,
    pub address: &'a str,
    pub asset: &'a Asset,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Cardano {
    pub security_parameter: u32,
    pub active_slots_coefficient: f64,
    pub block_stability_margin: u32,
    pub first_epoch_number: u32,
    pub first_epoch_timestamp_millis: u64,
    pub epoch_duration_millis: u64,
    pub first_slot_number: u64,
    pub slot_duration_millis: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StartPosition {
    pub block_number: u32,
    pub block_hash: String,
    pub block_timestamp_millis: u64,
    pub tx_index_in_block: u16,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Asset {
    /// Lowercase hexadecimal policy ID.
    pub policy: String,
    /// Lowercase hexadecimal asset name (the UTF-8 bytes in node config).
    pub name: String,
}

impl Asset {
    pub fn unit(&self) -> String {
        format!("{}{}", self.policy, self.name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Provenance {
    pub repository: String,
    pub commit: String,
    /// Consumed node file paths and the SHA-256 of their original bytes.
    pub files: BTreeMap<String, String>,
}

#[derive(Debug, Error)]
pub enum ProfileError {
    #[error("unsupported_network: {0}")]
    UnsupportedNetwork(String),
    #[error("invalid_profile: {0}")]
    Invalid(#[from] serde_json::Error),
}

/// The `multi_asset` IDs of the fixed descriptors of a network, by unit.
/// Mainnet and Preprod carry the IDs their converted databases and published
/// snapshot files hold; another network numbers its units in bytewise order.
/// The table lives beside the profiles, not in them, so that a profile's
/// hash stays the one each database stores.
pub fn fixed_descriptor_ids(profile: &Profile) -> Vec<(String, i64)> {
    use AssetRole::{Auth, Bridge, Cnight, Council, PermissionedCandidates, TechnicalCommittee};
    let order: Vec<String> = match profile.network.as_str() {
        "mainnet" => [
            Cnight,
            PermissionedCandidates,
            Council,
            TechnicalCommittee,
            Auth,
            Bridge,
        ]
        .iter()
        .map(|role| profile.assets.get(*role).unit())
        .collect(),
        "preprod" => [
            TechnicalCommittee,
            Auth,
            Council,
            Cnight,
            Bridge,
            PermissionedCandidates,
        ]
        .iter()
        .map(|role| profile.assets.get(*role).unit())
        .collect(),
        _ => crate::assets::fixed_units(profile).into_iter().collect(),
    };
    let mut ids: Vec<(String, i64)> = Vec::new();
    for unit in order {
        if !ids.iter().any(|(known, _)| *known == unit) {
            let next = ids.len() as i64 + 1;
            ids.push((unit, next));
        }
    }
    ids
}

/// The networks db-sync-alt serves: each name with its compiled profile and
/// the Cardano network magic a provider's `/genesis` names for it. Every
/// command selects its network from this table, by exact name.
const NETWORKS: [(&str, &str, u32); 3] = [
    (
        "mainnet",
        include_str!("../profiles/mainnet.json"),
        764_824_073,
    ),
    ("preprod", include_str!("../profiles/preprod.json"), 1),
    ("preview", include_str!("../profiles/preview.json"), 2),
];

/// The names of the networks db-sync-alt serves, in the order of the table.
pub fn networks() -> impl Iterator<Item = &'static str> {
    NETWORKS.iter().map(|(name, _, _)| *name)
}

fn network(name: &str) -> Option<&'static (&'static str, &'static str, u32)> {
    NETWORKS.iter().find(|(known, _, _)| *known == name)
}

/// The Cardano network magic of a supported network, as a provider's
/// `/genesis` names it.
pub fn network_magic(name: &str) -> Option<u32> {
    network(name).map(|(_, _, magic)| *magic)
}

impl Profile {
    /// The compiled profile of a network the table names; any other name is
    /// refused.
    pub fn load(name: &str) -> Result<Self, ProfileError> {
        let (_, json, _) =
            network(name).ok_or_else(|| ProfileError::UnsupportedNetwork(name.to_owned()))?;
        Ok(serde_json::from_str(json)?)
    }

    /// Hash the complete deterministic profile representation, including provenance.
    pub fn hash(&self) -> Result<String, serde_json::Error> {
        Ok(format!("{:x}", Sha256::digest(serde_json::to_vec(self)?)))
    }

    /// The council and the technical committee, in that order.
    pub fn governance(&self) -> [Governance<'_>; 2] {
        [
            Governance {
                name: "council",
                address: &self.addresses.council,
                asset: &self.assets.council,
            },
            Governance {
                name: "technical_committee",
                address: &self.addresses.technical_committee,
                asset: &self.assets.technical_committee,
            },
        ]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each network of the table loads by its name the profile generated
    /// from its own node files, with its own Cardano values.
    #[test]
    fn every_network_loads_its_own_profile() {
        assert_eq!(
            networks().collect::<Vec<_>>(),
            ["mainnet", "preprod", "preview"]
        );
        for (network, k, epoch, first_epoch, first_slot, start, index) in [
            (
                "mainnet",
                2160,
                432_000_000,
                1_596_059_091_000,
                4_492_800,
                13_164_005,
                1,
            ),
            (
                "preprod",
                2160,
                432_000_000,
                1_655_769_600_000,
                86_400,
                4_500_197,
                4,
            ),
            ("preview", 432, 86_400_000, 1_666_656_000_000, 0, 0, 0),
        ] {
            let profile = Profile::load(network).unwrap();
            assert_eq!(profile.network, network);
            assert_eq!(profile.node_release, NODE_RELEASE);
            assert_eq!(profile.provenance.commit, NODE_COMMIT);
            assert_eq!(profile.provenance.files.len(), 10);
            for path in profile.provenance.files.keys() {
                assert!(
                    path.starts_with(&format!("res/{network}/"))
                        || path == "res/cfg/default.toml"
                        || *path == format!("res/cfg/{network}.toml"),
                    "{network}: {path}"
                );
            }
            let cardano = &profile.cardano;
            assert_eq!(cardano.security_parameter, k, "{network}");
            assert_eq!(cardano.active_slots_coefficient, 0.05);
            assert_eq!(cardano.block_stability_margin, 30);
            assert_eq!(cardano.epoch_duration_millis, epoch, "{network}");
            assert_eq!(
                cardano.first_epoch_timestamp_millis, first_epoch,
                "{network}"
            );
            assert_eq!(cardano.first_slot_number, first_slot, "{network}");
            assert_eq!(cardano.slot_duration_millis, 1_000);
            assert_eq!(profile.start.block_number, start, "{network}");
            assert_eq!(profile.start.tx_index_in_block, index, "{network}");
            assert_eq!(profile.hash().unwrap().len(), 64);
            let mut changed = profile.clone();
            changed.cardano.block_stability_margin += 1;
            assert_ne!(profile.hash().unwrap(), changed.hash().unwrap());
        }
        let preview = Profile::load("preview").unwrap();
        assert_eq!(preview.cardano.first_epoch_number, 0);
        assert_eq!(preview.start.block_hash, "0".repeat(64));
        assert_eq!(preview.start.block_timestamp_millis, 0);
    }

    /// A network is selected by its exact name; nothing else loads.
    #[test]
    fn unknown_networks_are_refused() {
        for network in ["", "Mainnet", "PREVIEW", "testnet", "preview ", "other"] {
            assert!(
                matches!(
                    Profile::load(network),
                    Err(ProfileError::UnsupportedNetwork(ref name)) if name == network
                ),
                "{network:?}"
            );
            assert_eq!(network_magic(network), None, "{network:?}");
        }
    }

    #[test]
    fn each_network_has_its_magic() {
        assert_eq!(network_magic("mainnet"), Some(764_824_073));
        assert_eq!(network_magic("preprod"), Some(1));
        assert_eq!(network_magic("preview"), Some(2));
        for network in networks() {
            assert!(network_magic(network).is_some(), "{network}");
        }
    }

    /// The profile hash is bound into every database and snapshot file; the
    /// typed roles must serialise exactly as the generated JSON did.
    #[test]
    fn profile_hashes_are_pinned() {
        for (network, hash) in [
            (
                "mainnet",
                "05dd2c46edf6f188f1a9ff45cdd97dcfab937f5ff6352fd71c3adcae3057925a",
            ),
            (
                "preprod",
                "d17155cf527bf7e7db83f9815b3a5eb4aa4d554877c75e0d2706781a3e4170d8",
            ),
            (
                "preview",
                "83f053464e3edd337877e984fa7aed4e9aff701282093023ff00442530eacb52",
            ),
        ] {
            assert_eq!(
                Profile::load(network).unwrap().hash().unwrap(),
                hash,
                "{network}"
            );
        }
    }

    /// Preview has no descriptor IDs of a converted database or a published
    /// file to keep: its fixed units are numbered in bytewise order, each
    /// unit once.
    #[test]
    fn preview_descriptor_ids_are_bytewise() {
        let profile = Profile::load("preview").unwrap();
        assert_eq!(
            fixed_descriptor_ids(&profile),
            [
                (
                    "24dccfce2576ae6fa7149bc485850656ae6faf9f4158891316773a78",
                    1
                ),
                (
                    "57827ae51eed76cef38c99bd2f97cdf0055ef714d6c9bdf3078a1b9f",
                    2
                ),
                (
                    "7e69087d98fac5869eac14e13dfb6f98228c41e638aa2a59d1f85e9c",
                    3
                ),
                (
                    "895f09b002941417f53e28c7a4f1a7e4d90ac2afa1da0ba5c66f8ccb",
                    4
                ),
                (
                    "d2dbff622e509dda256fedbd31ef6e9fd98ed49ad91d5c0e07f68af1",
                    5
                ),
            ]
            .map(|(unit, id)| (unit.to_owned(), id))
        );
    }

    #[test]
    fn roles_name_every_field_once() {
        let profile = Profile::load("mainnet").unwrap();
        let value = serde_json::to_value(&profile).unwrap();
        let assets = AssetRole::ALL.map(AssetRole::name);
        let addresses = AddressRole::ALL.map(AddressRole::name);
        assert_eq!(
            value["assets"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            assets.iter().collect::<Vec<_>>()
        );
        assert_eq!(
            value["addresses"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            addresses.iter().collect::<Vec<_>>()
        );
        for (role, asset) in profile.assets.iter() {
            assert_eq!(value["assets"][role.name()]["policy"], asset.policy);
        }
        for (role, address) in profile.addresses.iter() {
            assert_eq!(value["addresses"][role.name()], address);
        }
        let mut missing = value.clone();
        missing["assets"].as_object_mut().unwrap().remove("bridge");
        assert!(serde_json::from_value::<Profile>(missing).is_err());
        let mut extra = value;
        extra["addresses"]["other"] = serde_json::json!("addr1");
        assert!(serde_json::from_value::<Profile>(extra).is_err());
    }

    #[test]
    fn preprod_keeps_bridge_genesis_and_config_input_units_distinct() {
        let profile = Profile::load("preprod").unwrap();
        assert_eq!(profile.assets.ics.name, "");
        assert_eq!(profile.assets.reserve.name, "");
        assert_eq!(profile.assets.bridge.name, "4e49474854");
        assert_eq!(profile.assets.bridge.policy, profile.assets.ics.policy);
        assert_ne!(profile.assets.bridge.unit(), profile.assets.ics.unit());
    }
}
