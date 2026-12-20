use nsh_engine::{EngineConfig, Root};
use nsh_testing::Headless;

use crate::App;

#[test]
fn renders_app_root() -> Result<(), String> {
    let mut app =
        Headless::start(EngineConfig::new(Root::of::<App>())).map_err(|err| err.to_string())?;
    app.wait_for("pcode")?;
    if !app.screen().shows("pcode") {
        return Err("expected app root to show pcode".to_owned());
    }
    Ok(())
}
