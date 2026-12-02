#[cfg(all(target_family = "wasm", not(feature = "agents")))]
mod board_wasm;
#[cfg(all(target_family = "wasm", feature = "agents"))]
#[cfg_attr(
    not(feature = "full"),
    expect(
        dead_code,
        reason = "a Claude gate log module parses every configuration field and reads only its own"
    )
)]
mod wasm;
