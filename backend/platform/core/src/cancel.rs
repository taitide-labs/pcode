use std::future::pending;
use std::sync::Arc;

use pcode_contracts_core::{BoxFuture, CancelSignal, CancelToken};
use tokio::sync::watch;

#[derive(Debug, Clone)]
pub struct WatchCancelHandle {
    tx: Arc<watch::Sender<bool>>,
}

#[derive(Debug, Clone)]
pub struct WatchCancelSignal {
    rx: watch::Receiver<bool>,
}

impl WatchCancelHandle {
    #[must_use]
    pub fn pair() -> (Self, CancelToken) {
        let (tx, rx) = watch::channel(false);
        let handle = Self { tx: Arc::new(tx) };
        let token = CancelToken::from_signal(Arc::new(WatchCancelSignal { rx }));
        (handle, token)
    }

    #[must_use]
    pub fn signal(&self) -> WatchCancelSignal {
        WatchCancelSignal {
            rx: self.tx.subscribe(),
        }
    }

    #[must_use]
    pub fn token(&self) -> CancelToken {
        CancelToken::from_signal(Arc::new(self.signal()))
    }

    pub fn cancel(&self) {
        let _sent = self.tx.send(true);
    }

    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        *self.tx.borrow()
    }
}

impl WatchCancelSignal {
    #[must_use]
    pub fn into_token(self) -> CancelToken {
        CancelToken::from_signal(Arc::new(self))
    }
}

impl CancelSignal for WatchCancelSignal {
    fn is_cancelled(&self) -> bool {
        *self.rx.borrow()
    }

    fn cancelled(&self) -> BoxFuture<'_, ()> {
        let mut rx = self.rx.clone();
        Box::pin(async move {
            if *rx.borrow_and_update() {
                return;
            }
            while rx.changed().await.is_ok() {
                if *rx.borrow_and_update() {
                    return;
                }
            }
            if *rx.borrow() {
                return;
            }
            pending::<()>().await;
        })
    }
}

const _: () = {
    const fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<WatchCancelHandle>();
    assert_send_sync::<WatchCancelSignal>();
};
