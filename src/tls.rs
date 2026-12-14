//! TLS for everything that the service connects to.

use std::sync::{Arc, LazyLock};

use rustls::crypto::CryptoProvider;

/// The cryptography of all connections. It is ring, because aws-lc needs a C toolchain and NASM to build.
pub fn provider() -> Arc<CryptoProvider> {
    static PROVIDER: LazyLock<Arc<CryptoProvider>> = LazyLock::new(|| {
        #[expect(
            deprecated,
            reason = "only because ring has no post-quantum algorithms"
        )]
        let provider = rustls::crypto::ring::default_provider();
        // The clients for Kubernetes and HTTP take the default one of the process.
        let _ = provider.clone().install_default();
        Arc::new(provider)
    });
    PROVIDER.clone()
}
