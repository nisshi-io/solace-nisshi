// Copyright (c) Solace Corporation
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::path::Path;

use serde::Deserialize;

use crate::runner::settings::{PYTHON_IMAGE, RUST_IMAGE};

/// The image that a driver in a container, other than the Java driver, runs in: the `image`
/// of its driver in `drivers.json`, which names one of the images that this crate pins by
/// digest.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "lowercase")]
pub(crate) enum DriverImage {
    /// The Rust image, whose driver is a binary.
    Rust,
    /// The Python image, whose driver is a script.
    Python,
}

impl DriverImage {
    /// Returns the image's reference, pinned by digest.
    pub(crate) fn reference(self) -> &'static str {
        match self {
            Self::Rust => RUST_IMAGE,
            Self::Python => PYTHON_IMAGE,
        }
    }

    /// Returns the command that runs the driver `binary`, an absolute path, in this image. The
    /// driver's own arguments follow it.
    pub(crate) fn command(self, binary: &Path) -> Vec<String> {
        let binary = binary.to_string_lossy().into_owned();
        match self {
            Self::Rust => vec![binary],
            Self::Python => vec!["python3".to_owned(), binary],
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_rust_driver_runs_its_binary() {
        assert_eq!(
            DriverImage::Rust.command(Path::new("/work/driver")),
            ["/work/driver"]
        );
    }

    #[test]
    fn a_python_driver_runs_its_script_with_python() {
        assert_eq!(
            DriverImage::Python.command(Path::new("/source/scenario.py")),
            ["python3", "/source/scenario.py"]
        );
    }

    #[test]
    fn drivers_json_names_an_image_in_lower_case() {
        let image: DriverImage = serde_json::from_str("\"python\"").unwrap();
        assert_eq!(image, DriverImage::Python);
        assert_eq!(image.reference(), PYTHON_IMAGE);
    }
}
