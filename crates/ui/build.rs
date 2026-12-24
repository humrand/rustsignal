fn main() {
    slint_build::compile("ui/app.slint").expect("slint compile");
    // libwebrtc.a (RingRTC) incluye su propia copia de la std de Rust: se permiten símbolos duplicados.
    if std::env::var_os("CARGO_FEATURE_CALLS").is_some() {
        println!("cargo:rustc-link-arg-bins=-Wl,--allow-multiple-definition");
    }
}
