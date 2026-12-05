//! Suspend synchronous codec I/O on Workers using WebAssembly JS Promise
//! Integration. A native decoder thread exercises the same bounded protocol.
use std::io;

use futures_channel::{mpsc, oneshot};

use crate::{Error, Result};

pub(crate) type Reply<T> = oneshot::Sender<io::Result<T>>;

#[derive(Clone, Copy)]
pub(crate) struct ReadRange {
    pub volume: usize,
    pub offset: u64,
    pub length: usize,
}

pub(crate) enum Event {
    VolumeSize(usize, Reply<u64>),
    Read(usize, u64, usize, Reply<Vec<u8>>),
    ReadAhead(ReadRange, ReadRange, Reply<(Vec<u8>, Option<Vec<u8>>)>),
    ReadPage(u32, usize, Reply<Vec<u8>>),
    ReadFragments(u32, Vec<usize>, Reply<Vec<Vec<u8>>>),
    /// Replies with the written buffer for reuse.
    WritePage(u32, usize, Vec<u8>, Reply<Vec<u8>>),
    /// Replies with the second buffer for reuse.
    WritePagePair(u32, [(usize, Vec<u8>); 2], Reply<Vec<u8>>),
    ReleaseWindow(u32),
    Rar5Catalog(Option<crate::Rar5Member>),
    Rar5Prefix(crate::Rar5Member, usize, Reply<()>),
    Rar5Progress(crate::Rar5Progress),
    Begin(String, u64, Reply<()>),
    Write(Vec<u8>, Reply<()>),
    End(Reply<()>),
    Done(Result<()>),
}

#[derive(Clone)]
pub(crate) struct Bridge(mpsc::UnboundedSender<Event>);

impl Bridge {
    pub(crate) fn emit(&self, event: Event) -> Result<()> {
        self.0.unbounded_send(event).map_err(|_| Error::Runtime)
    }

    pub(crate) fn release_window(&self, window: u32) {
        let _ = self.0.unbounded_send(Event::ReleaseWindow(window));
    }

    pub(crate) fn call<T: Send + 'static>(
        &self,
        event: impl FnOnce(Reply<T>) -> Event,
    ) -> io::Result<T> {
        let (sender, receiver) = oneshot::channel();
        self.0.unbounded_send(event(sender)).map_err(|_| closed())?;
        platform::wait(receiver)
    }
}

fn closed() -> io::Error {
    io::Error::new(io::ErrorKind::BrokenPipe, "archive I/O closed")
}

pub(crate) fn start(
    decode: impl FnOnce(Bridge) -> Result<()> + Send + 'static,
) -> Result<mpsc::UnboundedReceiver<Event>> {
    let (sender, receiver) = mpsc::unbounded();
    let done = sender.clone();
    platform::launch(
        Box::new(move || {
            let result = decode(Bridge(sender.clone()));
            let _ = sender.unbounded_send(Event::Done(result));
        }),
        done,
    )?;
    Ok(receiver)
}

#[cfg(not(target_arch = "wasm32"))]
mod platform {
    use super::*;

    pub(super) fn wait<T>(receiver: oneshot::Receiver<io::Result<T>>) -> io::Result<T> {
        futures_executor::block_on(receiver).map_err(|_| closed())?
    }

    pub(super) fn launch(
        task: Box<dyn FnOnce() + Send>,
        _: mpsc::UnboundedSender<Event>,
    ) -> Result<()> {
        std::thread::Builder::new().spawn(task).map_err(Error::Io)?;
        Ok(())
    }
}

#[cfg(target_arch = "wasm32")]
#[allow(
    deprecated,
    reason = "The Workers runtime implements WebAssembly JS Promise Integration"
)]
mod platform {
    use std::{cell::RefCell, rc::Rc};

    use js_sys::{Function, Promise, Reflect, WebAssembly};
    use wasm_bindgen::{prelude::*, JsCast};
    use wasm_bindgen_futures::{future_to_promise, spawn_local, JsFuture};

    use super::*;

    #[wasm_bindgen]
    extern "C" {
        #[wasm_bindgen(js_namespace = Promise, js_name = resolve, suspending)]
        fn wait_for_archive_io(promise: &Promise) -> JsValue;
    }

    // The task is taken synchronously on entry, before the first suspension.
    thread_local! {
        static TASK: RefCell<Option<Box<dyn FnOnce() + Send>>> = RefCell::new(None);
    }

    #[wasm_bindgen(jspi)]
    pub fn run_archive_decoder() {
        if let Some(task) = TASK.take() {
            task();
        }
    }

    pub(super) fn wait<T: 'static>(receiver: oneshot::Receiver<io::Result<T>>) -> io::Result<T> {
        let output = Rc::new(RefCell::new(None));
        let complete = output.clone();
        let promise = future_to_promise(async move {
            complete.replace(Some(
                receiver
                    .await
                    .map_err(|_| closed())
                    .and_then(|result| result),
            ));
            Ok(JsValue::UNDEFINED)
        });
        wait_for_archive_io(&promise);
        output.take().ok_or_else(closed)?
    }

    pub(super) fn launch(
        task: Box<dyn FnOnce() + Send>,
        done: mpsc::UnboundedSender<Event>,
    ) -> Result<()> {
        let func = Reflect::get(&wasm_bindgen::exports(), &"run_archive_decoder".into())
            .ok()
            .and_then(|f| f.dyn_into::<Function>().ok())
            .ok_or(Error::Runtime)?;
        let run = WebAssembly::promising(&func);
        TASK.replace(Some(task));
        let result = run.call0(&JsValue::UNDEFINED);
        TASK.take();
        let promise = result
            .ok()
            .and_then(|p| p.dyn_into::<Promise>().ok())
            .ok_or(Error::Runtime)?;
        spawn_local(async move {
            if JsFuture::from(promise).await.is_err() {
                let _ = done.unbounded_send(Event::Done(Err(Error::Runtime)));
            }
        });
        Ok(())
    }
}
