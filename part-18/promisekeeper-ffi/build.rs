//! Compiles the C library and, behind `regenerate-bindings`, regenerates the Rust bindings.

fn main() {
    println!("cargo:rerun-if-changed=c/pk_tools.h");
    println!("cargo:rerun-if-changed=c/pk_tools.c");
    println!("cargo:rerun-if-changed=build.rs");

    cc::Build::new()
        .file("c/pk_tools.c")
        .include("c")
        .warnings(true)
        .compile("pk_tools");

    #[cfg(feature = "regenerate-bindings")]
    generate_bindings();
}

#[cfg(feature = "regenerate-bindings")]
fn generate_bindings() {
    let bindings = bindgen::Builder::default()
        .header("c/pk_tools.h")
        .allowlist_function("pk_.*")
        .allowlist_type("pk_.*")
        .allowlist_var("PK_.*")
        // A C enum can hold values Rust does not know about. Constants in a module keep that safe.
        .constified_enum_module("pk_status")
        .generate()
        .expect("bindgen could not read c/pk_tools.h (is libclang installed? set LIBCLANG_PATH)");
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR").expect("OUT_DIR"));
    bindings
        .write_to_file(out.join("bindings.rs"))
        .expect("write bindings");
}
