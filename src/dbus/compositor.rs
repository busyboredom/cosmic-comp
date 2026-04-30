// SPDX-License-Identifier: GPL-3.0-only

use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicI32, Ordering},
};

use futures_executor::ThreadPool;
use tracing::{error, trace};
use zbus::object_server::SignalEmitter;

pub struct CosmicCompositor;

#[zbus::interface(name = "com.system76.CosmicCompositor")]
impl CosmicCompositor {
    #[zbus(signal)]
    pub async fn focused_pid_changed(ctx: &SignalEmitter<'_>, pid: i32) -> zbus::Result<()>;
}

#[derive(Debug)]
pub struct CosmicCompositorState {
    executor: ThreadPool,
    conn: Arc<OnceLock<zbus::Connection>>,
    last_pid: AtomicI32,
}

impl CosmicCompositorState {
    pub fn new(executor: &ThreadPool) -> Self {
        let conn_cell = Arc::new(OnceLock::new());
        let conn_cell_clone = conn_cell.clone();

        executor.spawn_ok(async move {
            match serve().await {
                Ok(conn) => {
                    if conn_cell_clone.set(conn).is_err() {
                        error!("Failed to set D-Bus connection for CosmicCompositor");
                    }
                }
                Err(err) => {
                    error!("Failed to serve `com.system76.CosmicCompositor`: {err}");
                }
            }
        });

        Self {
            executor: executor.clone(),
            conn: conn_cell,
            last_pid: AtomicI32::new(-1),
        }
    }

    pub fn emit_focused_pid(&self, pid: i32) {
        if self.last_pid.swap(pid, Ordering::SeqCst) == pid {
            return;
        }

        let Some(conn) = self.conn.get() else {
            trace!("D-Bus connection not ready, skipping FocusedPidChanged signal");
            return;
        };

        let conn = conn.clone();
        self.executor.spawn_ok(async move {
            let emitter = SignalEmitter::new(&conn, "/com/system76/CosmicCompositor").unwrap();
            if let Err(err) = CosmicCompositor::focused_pid_changed(&emitter, pid).await {
                error!("Failed to emit FocusedPidChanged signal: {err}");
            }
        });
    }
}

async fn serve() -> zbus::Result<zbus::Connection> {
    let conn = zbus::Connection::session().await?;
    conn.object_server()
        .at("/com/system76/CosmicCompositor", CosmicCompositor)
        .await?;
    conn.request_name("com.system76.CosmicCompositor").await?;
    Ok(conn)
}
