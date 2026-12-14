//! Hyperliquid / Entropy public orderbook frame parser (`l2Book`).

/// Hyperliquid `l2Book` frame: `data.levels` is `[bids, asks]`, each
/// level `{"px", "sz", "n"}`. Returns `(bids, asks)` as float pairs.
pub type HlL2Sides = (Vec<(f64, f64)>, Vec<(f64, f64)>);

pub fn parse_hl_l2book(v: &serde_json::Value) -> Option<HlL2Sides> {
    let data = v.get("data")?;
    let levels = data.get("levels")?.as_array()?;
    if levels.len() < 2 {
        return None;
    }
    let parse_side = |side: &serde_json::Value| -> Option<Vec<(f64, f64)>> {
        side.as_array().map(|rows| {
            rows.iter()
                .filter_map(|r| {
                    let px = r.get("px").and_then(|p| p.as_str())?.parse::<f64>().ok()?;
                    let sz = r.get("sz").and_then(|s| s.as_str())?.parse::<f64>().ok()?;
                    Some((px, sz))
                })
                .collect()
        })
    };
    Some((parse_side(&levels[0])?, parse_side(&levels[1])?))
}
