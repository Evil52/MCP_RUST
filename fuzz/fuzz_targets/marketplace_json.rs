use mcp_marketplace_types::{Marketplace, StoreId};

fn main() {
    afl::fuzz!(|input: &[u8]| check_round_trip(input));
}

fn check_round_trip(input: &[u8]) {
    if let Ok(store) = serde_json::from_slice::<StoreId>(input) {
        let json = serde_json::to_vec(&store).expect("store ID serializes");
        assert_eq!(
            serde_json::from_slice::<StoreId>(&json).expect("serialized store ID parses"),
            store
        );
    }
    if let Ok(marketplace) = serde_json::from_slice::<Marketplace>(input) {
        let json = serde_json::to_vec(&marketplace).expect("marketplace serializes");
        assert_eq!(
            serde_json::from_slice::<Marketplace>(&json).expect("serialized marketplace parses"),
            marketplace
        );
    }
}
