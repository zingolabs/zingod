//! Wire address string ↔ the [`Receiver`] the transparent-address index keys rows by
//!
//! - legacy t-address = P2PKH / P2SH
//! - PQ lookup address (`service.proto` `Address`) = ZIP 316 Revision 2 Unified Address whose
//!   only receiver = one ZIP 273 post-quantum receiver (`scheme ‖ commitment`, format 0 implied)

use zcash_address::unified::{self, Container as _, Encoding as _};
use zcash_address::{ConversionError, TryFromAddress, ZcashAddress};
use zcash_protocol::consensus::NetworkType;
use zcash_transparent::address::TransparentAddress;
use zcash_transparent::bundle::pq;
use zingod_index_transparent_address::Receiver;
use zingod_primitives::types::PqLock;

use super::info::chain_name;

/// `service.proto` `Address`: longer strings rejected
pub(super) const MAX_ADDRESS_CHARS: usize = 256;

/// Why an address string names no [`Receiver`] of this network's index
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum AddressError {
    #[error("{chars} characters, and an address has at most {MAX_ADDRESS_CHARS}")]
    TooLong { chars: usize },

    #[error("{0}")]
    Unparseable(zcash_address::ParseError),

    #[error("a {} address, and this index is {}", chain_name(*actual), chain_name(*expected))]
    ForeignNetwork { expected: NetworkType, actual: NetworkType },

    #[error("not a transparent address")]
    NotTransparent,

    #[error("a unified address with receivers other than one post-quantum receiver")]
    NotPqLookup,
}

/// Wire address string → its [`Receiver`] on `network`
///
/// - only `network`'s encodings (a foreign one would answer from this network's rows)
/// - PQ lookup address: metadata items allowed and ignored (expiry included), uppercase accepted
pub(super) fn decode_receiver(
    encoded: &str,
    network: NetworkType,
) -> Result<Receiver, AddressError> {
    let chars = encoded.chars().count();
    if chars > MAX_ADDRESS_CHARS {
        return Err(AddressError::TooLong { chars });
    }
    let address = encoded.parse::<ZcashAddress>().map_err(AddressError::Unparseable)?;
    match address.convert_if_network::<Keyed>(network) {
        Ok(Keyed(receiver)) => Ok(receiver),
        Err(ConversionError::IncorrectNetwork { expected, actual }) => {
            Err(AddressError::ForeignNetwork { expected, actual })
        }
        Err(ConversionError::Unsupported(_)) => Err(AddressError::NotTransparent),
        Err(ConversionError::User(rejected)) => Err(rejected),
    }
}

/// Canonical PQ lookup address of a format 0 lock on `network`: lowercase, no metadata
/// (`GetAddressUtxosReply.address` of a PQ coin)
pub(super) fn encode_pq_lookup_address(
    scheme: pq::Scheme,
    commitment: &pq::Commitment,
    network: NetworkType,
) -> String {
    let scheme = unified::PqScheme::from_u8(scheme.to_byte());
    let receiver = unified::PqP2shReceiver::from_parts(scheme, *commitment.as_bytes());
    let items = vec![unified::Uitem::Data(unified::Receiver::PqP2sh(receiver))];
    unified::Address::try_from_items(unified::Revision::R2, items)
        .expect("one post-quantum receiver alone = a valid Revision 2 address")
        .encode(&network)
}

/// What the index can key: P2PKH, P2SH, a PQ lookup address (TEX, shielded = unsupported)
struct Keyed(Receiver);

impl TryFromAddress for Keyed {
    type Error = AddressError;

    fn try_from_transparent_p2pkh(
        _: NetworkType,
        data: [u8; 20],
    ) -> Result<Self, ConversionError<Self::Error>> {
        Ok(Self(Receiver::Address(TransparentAddress::PublicKeyHash(data))))
    }

    fn try_from_transparent_p2sh(
        _: NetworkType,
        data: [u8; 20],
    ) -> Result<Self, ConversionError<Self::Error>> {
        Ok(Self(Receiver::Address(TransparentAddress::ScriptHash(data))))
    }

    /// - one post-quantum receiver alone ⇒ Revision 2, `tu` prefix (`zcash_address`: Revision 0
    ///   requires an Orchard receiver beside it, `zu` refuses it)
    fn try_from_unified(
        _: NetworkType,
        address: unified::Address,
    ) -> Result<Self, ConversionError<Self::Error>> {
        match address.items().as_slice() {
            [unified::Receiver::PqP2sh(receiver)] => Ok(Self(Receiver::Pq(PqLock {
                format: pq::Format::V0,
                scheme: pq::Scheme::from_byte(receiver.scheme().to_u8()),
                commitment: pq::Commitment::from_bytes(*receiver.commitment()),
            }))),
            _ => Err(ConversionError::User(AddressError::NotPqLookup)),
        }
    }
}

#[cfg(test)]
mod tests {
    use zcash_address::unified::{MetadataItem, PqP2shReceiver, PqScheme, Revision, Uitem};
    use zcash_address::ToAddress as _;

    use super::*;

    /// Pinned strings (a `zcash_address` change to the HRPs, the provisional typecode 0x04 or the
    /// padding moves these, where a round trip through it would not)
    ///
    /// - Bonsai lock `cc…cc` = these addresses, both directions, per network
    /// - ZIP 273's draft-review vector (Orchard + a typecode 0x04 receiver, testnet): parsed, and
    ///   refused for its second receiver
    #[test]
    fn pinned_pq_lookup_addresses_encode_and_decode_to_their_lock() {
        const ZIP_273_REVIEW: &str = "tutest1zrphze6tmkl60jytvaj5cp088kzlz6t698ey8m5ym9an9d03spemy6pjssejp8485mspu0d8wws84namazud8edmhe55z25hcauuhc4uy5hqew5t5kjq24a2xc5x7w9k93p85ddp0m5d3qxvuagm4td39yn4vgzh";
        let lock = PqLock {
            format: pq::Format::V0,
            scheme: pq::Scheme::BONSAI,
            commitment: pq::Commitment::from_bytes([0xcc; 32]),
        };
        #[rustfmt::skip]
        let pinned = [
            (NetworkType::Main,    "tu1vcmctuz4a8yfuz3dk8d2ajuyttxpj2egdx9nmh5cjsvxwr7hv7ysd7h7ja72exzrm0ys9u8czsfhwhymrsvp8n98"),
            (NetworkType::Test,    "tutest1yxz3at3edq285x6rpckwq3e3ccxl82e7rujf52jc0xw9z9qm63jepx6qdcj339h3x0w7sk27h2xrjh3reu9y6w37"),
            (NetworkType::Regtest, "turegtest1cunx7m459ypx0hklryu2puclqq042d4drdahcxh8rfms6qnkkmt2e9f4hfnjaj4auxtw94e95my5yw4cqspnv33l"),
        ];

        for (network, address) in pinned {
            let encoded = encode_pq_lookup_address(lock.scheme, &lock.commitment, network);
            assert_eq!(encoded, address, "{network:?}: the lock's canonical address");
            let decoded = decode_receiver(address, network);
            assert_eq!(decoded, Ok(Receiver::Pq(lock)), "{network:?}: {address}");
        }
        let reviewed = decode_receiver(ZIP_273_REVIEW, NetworkType::Test);
        assert_eq!(reviewed, Err(AddressError::NotPqLookup), "ZIP 273 review vector");
    }

    /// - canonical address = `tu…` per network, decoding back to the format 0 lock it names
    /// - same receiver with expiry + unknown metadata, or all uppercase → the same lock
    /// - legacy t-addresses → their hash
    /// - every other string refused by name, never keyed
    #[test]
    fn an_address_string_decodes_to_the_receiver_it_names_or_a_named_rejection() {
        let (main, test, regtest) = (NetworkType::Main, NetworkType::Test, NetworkType::Regtest);
        let lock = PqLock {
            format: pq::Format::V0,
            scheme: pq::Scheme::BONSAI,
            commitment: pq::Commitment::from_bytes([0xcc; 32]),
        };
        let pq_receiver =
            || unified::Receiver::PqP2sh(PqP2shReceiver::from_parts(PqScheme::BONSAI, [0xcc; 32]));
        let unified_of = |items: Vec<Uitem<unified::Receiver>>| {
            unified::Address::try_from_items(Revision::R2, items).expect("a valid container")
        };

        for (network, prefix) in [(main, "tu1"), (test, "tutest1"), (regtest, "turegtest1")] {
            let canonical = encode_pq_lookup_address(lock.scheme, &lock.commitment, network);
            assert!(canonical.starts_with(prefix), "{network:?}: {canonical} vs {prefix}…");
            assert_eq!(canonical, canonical.to_lowercase(), "{network:?}: canonical = lowercase");
            let decoded = decode_receiver(&canonical, network);
            assert_eq!(decoded, Ok(Receiver::Pq(lock)), "{network:?}: {canonical} round trip");
        }

        let canonical = encode_pq_lookup_address(lock.scheme, &lock.commitment, main);
        let with_metadata = unified_of(vec![
            Uitem::Data(pq_receiver()),
            Uitem::Metadata(MetadataItem::ExpiryHeight(1)),
            Uitem::Metadata(MetadataItem::ExpiryTime(1)),
            Uitem::Metadata(MetadataItem::Unknown { typecode: 0xC0, data: vec![0x07; 4] }),
        ])
        .encode(&main);
        assert_ne!(with_metadata, canonical, "metadata changes the string");
        let p2pkh = ZcashAddress::from_transparent_p2pkh(main, [0x11; 20]).encode();
        let p2sh = ZcashAddress::from_transparent_p2sh(main, [0x22; 20]).encode();
        #[rustfmt::skip]
        let keyed = [
            ("expired + unknown metadata", with_metadata.clone(),       Receiver::Pq(lock)),
            ("all uppercase",              canonical.to_uppercase(),    Receiver::Pq(lock)),
            ("p2pkh",                      p2pkh,                       Receiver::Address(TransparentAddress::PublicKeyHash([0x11; 20]))),
            ("p2sh",                       p2sh,                        Receiver::Address(TransparentAddress::ScriptHash([0x22; 20]))),
        ];
        for (case, encoded, receiver) in keyed {
            assert_eq!(decode_receiver(&encoded, main), Ok(receiver), "{case}: {encoded}");
        }

        let beside_orchard = unified_of(vec![
            Uitem::Data(pq_receiver()),
            Uitem::Data(unified::Receiver::Orchard([0x33; 43])),
        ]);
        let orchard_only = unified_of(vec![Uitem::Data(unified::Receiver::Orchard([0x33; 43]))]);
        let padded = unified_of(vec![
            Uitem::Data(pq_receiver()),
            Uitem::Metadata(MetadataItem::Unknown { typecode: 0xC0, data: vec![0x07; 120] }),
        ])
        .encode(&main);
        let foreign = encode_pq_lookup_address(lock.scheme, &lock.commitment, test);
        let unparsed = "tu1-not-an-address".parse::<ZcashAddress>().expect_err("not bech32m");
        #[rustfmt::skip]
        let refused = [
            ("post-quantum + orchard", beside_orchard.encode(&main),                         AddressError::NotPqLookup),
            ("orchard only",           orchard_only.encode(&main),                           AddressError::NotPqLookup),
            ("sapling",                ZcashAddress::from_sapling(main, [0x00; 43]).encode(), AddressError::NotTransparent),
            ("testnet's on mainnet",   foreign,                                              AddressError::ForeignNetwork { expected: main, actual: test }),
            ("not an address",         "tu1-not-an-address".to_owned(),                      AddressError::Unparseable(unparsed)),
            ("over 256 characters",    padded.clone(),                                       AddressError::TooLong { chars: padded.len() }),
        ];
        for (case, encoded, rejection) in refused {
            assert_eq!(decode_receiver(&encoded, main), Err(rejection), "{case}: {encoded}");
        }
        assert!(padded.len() > MAX_ADDRESS_CHARS, "premise: {} characters", padded.len());
        assert!(with_metadata.len() <= MAX_ADDRESS_CHARS, "premise: {}", with_metadata.len());
    }
}
