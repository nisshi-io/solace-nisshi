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

//! A lock that one thread at a time holds, and that knows which thread holds it.

use std::{
    sync::{Condvar, Mutex, MutexGuard, PoisonError},
    thread::{self, ThreadId},
};

/// A lock that one thread at a time holds, and that the holding thread can enter again.
///
/// The consumer runs the context's callbacks while it holds a gate, and a callback may call
/// the consumer on the same thread. A [`Mutex`] would deadlock on that call; a gate tells the
/// call that its own thread holds it already, and the call decides what to do.
#[derive(Debug, Default)]
pub(super) struct Gate {
    holder: Mutex<Option<ThreadId>>,
    released: Condvar,
}

/// How a thread entered a [`Gate`].
#[derive(Debug)]
#[must_use = "dropping the entry releases the gate"]
pub(super) enum Entry<'a> {
    /// The thread took the gate, and releases it when this drops.
    Took(#[expect(dead_code, reason = "held for its drop, which releases the gate")] Held<'a>),
    /// The thread held the gate already, further up its stack.
    Again,
}

/// The hold of a thread on a [`Gate`], which releases it when it drops.
#[derive(Debug)]
pub(super) struct Held<'a>(&'a Gate);

impl Gate {
    /// Takes the gate, and waits while another thread holds it.
    pub(super) fn enter(&self) -> Entry<'_> {
        let me = thread::current().id();
        let mut holder = self.holder();
        loop {
            match *holder {
                None => {
                    *holder = Some(me);
                    return Entry::Took(Held(self));
                }
                Some(thread) if thread == me => return Entry::Again,
                Some(_) => {
                    holder = self
                        .released
                        .wait(holder)
                        .unwrap_or_else(PoisonError::into_inner);
                }
            }
        }
    }

    /// Takes the gate, or returns `None` while another thread holds it.
    pub(super) fn try_enter(&self) -> Option<Entry<'_>> {
        let me = thread::current().id();
        let mut holder = self.holder();
        match *holder {
            None => {
                *holder = Some(me);
                Some(Entry::Took(Held(self)))
            }
            Some(thread) if thread == me => Some(Entry::Again),
            Some(_) => None,
        }
    }

    /// Returns whether the calling thread holds the gate.
    pub(super) fn held_here(&self) -> bool {
        *self.holder() == Some(thread::current().id())
    }

    /// Locks the holder, also after a panic of a thread that held the lock: the holder stays
    /// valid whatever a panic interrupts.
    fn holder(&self) -> MutexGuard<'_, Option<ThreadId>> {
        self.holder.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        *self.0.holder() = None;
        self.0.released.notify_one();
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, mpsc},
        time::Duration,
    };

    use super::*;

    #[test]
    fn the_holding_thread_enters_again() {
        let gate = Gate::default();
        let _took = gate.enter();
        assert!(gate.held_here());
        assert!(matches!(gate.enter(), Entry::Again));
        assert!(matches!(gate.try_enter(), Some(Entry::Again)));
    }

    #[test]
    fn another_thread_waits_until_the_holder_releases() {
        let gate = Arc::new(Gate::default());
        let events = Arc::new(Mutex::new(Vec::new()));
        let took = gate.enter();

        let other = Arc::clone(&gate);
        let recorded = Arc::clone(&events);
        let (entering, about_to_enter) = mpsc::channel();
        let waiting = thread::spawn(move || {
            assert!(other.try_enter().is_none());
            assert!(!other.held_here());
            _ = entering.send(());
            let entry = other.enter();
            recorded.lock().unwrap().push("entered");
            matches!(entry, Entry::Took(_))
        });

        // The other thread enters only after the release, whenever it reaches `enter`; the
        // pause lets it reach `enter` first, so that the test checks that it waits there.
        about_to_enter.recv().unwrap();
        thread::sleep(Duration::from_millis(50));
        events.lock().unwrap().push("released");
        drop(took);
        assert!(waiting.join().unwrap());
        assert_eq!(vec!["released", "entered"], *events.lock().unwrap());
        assert!(!gate.held_here());
    }
}
