#![cfg(target_arch = "wasm32")]

use hotpot::wasm::WasmBinding;
use wasm_bindgen::JsValue;
use wasm_bindgen_test::*;

wasm_bindgen_test_configure!(run_in_dedicated_worker);

#[wasm_bindgen_test]
async fn import_and_export() -> Result<(), JsValue> {
    let hotpot = WasmBinding::open("test.sqlite3").await?;

    let gpx = include_bytes!("fixtures/activities/sample.gpx");
    let corrupted = include_bytes!("fixtures/activities/corrupted.gpx");
    assert_eq!(hotpot.import_activity("sample.gpx", gpx.to_vec())?, 200);
    assert_eq!(
        hotpot.import_activity("corrupted.gpx", corrupted.to_vec())?,
        422
    );
    assert_eq!(hotpot.import_activity("sample.txt", vec![])?, 415);
    assert_eq!(hotpot.activity_count("")?, 1);

    assert!(
        hotpot
            .export_database()?
            .to_vec()
            .starts_with(b"SQLite format 3\0")
    );
    Ok(())
}
