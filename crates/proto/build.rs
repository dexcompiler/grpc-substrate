fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure().compile_protos(
        &[
            "../../proto/trading.proto",
            "../../proto/market_data.proto",
            "../../proto/portfolio.proto",
            "../../proto/account.proto",
        ],
        &["../../proto"],
    )?;
    Ok(())
}
