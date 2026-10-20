//! Unmodified Google Cloud speech contracts, with native Tonic clients and servers.

/// The complete imported Google protobuf package hierarchy.
#[allow(clippy::all, rustdoc::broken_intra_doc_links, rustdoc::bare_urls)]
pub mod google {
    pub mod api {
        include!("gen/google.api.rs");
    }
    pub mod cloud {
        pub mod speech {
            pub mod v2 {
                include!("gen/google.cloud.speech.v2.rs");
            }
        }
        pub mod texttospeech {
            pub mod v1 {
                include!("gen/google.cloud.texttospeech.v1.rs");
            }
        }
    }
    pub mod longrunning {
        include!("gen/google.longrunning.rs");
    }
    pub mod protobuf {
        pub use prost_types::*;
    }
    pub mod rpc {
        include!("gen/google.rpc.rs");
    }
}

pub use google::cloud::speech::v2 as stt;
pub use google::cloud::texttospeech::v1 as tts;

/// Complete descriptor set for gRPC reflection, including imports but not source info.
pub const FILE_DESCRIPTOR_SET: &[u8] = include_bytes!("google_descriptor_set.bin");

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use prost::Message;
    use prost_types::{FileDescriptorSet, ServiceDescriptorProto};

    use super::FILE_DESCRIPTOR_SET;

    fn service<'a>(
        descriptors: &'a FileDescriptorSet,
        package: &str,
        name: &str,
    ) -> &'a ServiceDescriptorProto {
        descriptors
            .file
            .iter()
            .filter(|file| file.package() == package)
            .flat_map(|file| &file.service)
            .find(|service| service.name() == name)
            .expect("upstream service is present")
    }

    #[test]
    fn descriptor_set_is_complete_and_has_no_source_info() {
        let descriptors = FileDescriptorSet::decode(FILE_DESCRIPTOR_SET).unwrap();
        let files: HashSet<_> = descriptors.file.iter().map(|file| file.name()).collect();
        for file in &descriptors.file {
            assert!(file.source_code_info.is_none());
            for dependency in &file.dependency {
                assert!(files.contains(dependency.as_str()), "missing {dependency}");
            }
        }
    }

    #[test]
    fn speech_services_preserve_unary_and_bidirectional_methods() {
        let descriptors = FileDescriptorSet::decode(FILE_DESCRIPTOR_SET).unwrap();
        for (package, name, unary, streaming) in [
            (
                "google.cloud.speech.v2",
                "Speech",
                "Recognize",
                "StreamingRecognize",
            ),
            (
                "google.cloud.texttospeech.v1",
                "TextToSpeech",
                "SynthesizeSpeech",
                "StreamingSynthesize",
            ),
        ] {
            let service = service(&descriptors, package, name);
            let unary = service.method.iter().find(|m| m.name() == unary).unwrap();
            assert!(!unary.client_streaming());
            assert!(!unary.server_streaming());
            let streaming = service
                .method
                .iter()
                .find(|m| m.name() == streaming)
                .unwrap();
            assert!(streaming.client_streaming());
            assert!(streaming.server_streaming());
        }
    }
}
