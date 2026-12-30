// Copyright 2026 FastLabs Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#![doc = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/", env!("CARGO_PKG_README")))]
#![deny(missing_docs)]

use std::pin::Pin;

pub use futures_core::Stream;

mod buffer;
pub use self::buffer::FutureSet;

mod combinators;
pub use self::combinators::StreamExt;
pub use self::combinators::TryStreamExt;

mod sources;
pub use self::sources::from_future;
pub use self::sources::from_iter;
pub use self::sources::once;
pub use self::sources::poll_fn;

/// A type-erased stream that can move between threads.
pub type BoxedStream<'a, T> = Pin<Box<dyn Stream<Item = T> + Send + 'a>>;

// Only the first field is structurally pinned. An adapter can freely replace
// its bookkeeping without requiring callbacks or buffered values to be Unpin.
struct Adapt<S, A>(S, A);

impl<S: Unpin, A> Unpin for Adapt<S, A> {}

impl<S, A> Adapt<S, A> {
    fn project(self: Pin<&mut Self>) -> (Pin<&mut S>, &mut A) {
        // SAFETY: the fields are disjoint. The private wrapper never moves the
        // first field once pinned, and drops it in place even on cancellation.
        unsafe {
            let Self(source, state) = self.get_unchecked_mut();
            (Pin::new_unchecked(source), state)
        }
    }
}
