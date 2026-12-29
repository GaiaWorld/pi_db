use crossbeam_channel::bounded;
use pi_async_rt::rt::{AsyncRuntime, multi_thread::MultiTaskRuntimeBuilder, serial::AsyncValue};
use pi_async_transaction::manager_2pc::Transaction2PcManager;
use pi_atom::Atom;
use pi_db::{
    KVDBTableType, KVTableMeta,
    db::{KVDBManager, KVDBManagerBuilder},
    utils::KVDBEvent,
};
use pi_guid::{Guid, GuidGen};
use pi_store::commit_logger::{CommitLogger, CommitLoggerBuilder};
use pi_time::run_nanos;
use std::path::Path;

pub fn db_test(db: String) -> Result<(), String> {
    let builder = MultiTaskRuntimeBuilder::default();
    let rt = builder.build();
    let (s, r) = bounded(1);
    let s_copy = s.clone();
    let mut count = 0;
    let _ = rt.spawn(async move {
        let listener = move |_db_mgr: &KVDBManager<usize, CommitLogger>,
                             tr_mgr: &Transaction2PcManager<usize, CommitLogger>,
                             events: &mut Vec<KVDBEvent<Guid>>| {
            for event in events.iter() {
                if matches!(
                    event,
                    KVDBEvent::ConfirmCommited(
                        _,
                        _,
                        KVDBTableType::LogOrdTab | KVDBTableType::BtreeOrdTab,
                        _,
                        _
                    )
                ) {
                    count += 1;
                }
            }
            events.clear();
            println!(
                "!!!!!!> start total: {:?}, end total: {:?}, active: {:?}, count:{count}",
                tr_mgr.produced_transaction_total(),
                tr_mgr.consumed_transaction_total(),
                tr_mgr.transaction_len()
            );
            if tr_mgr.produced_transaction_total() == tr_mgr.consumed_transaction_total()
                && tr_mgr.transaction_len() == 0
                && count == tr_mgr.consumed_transaction_total()
            {
                let _ = s.send(Ok(()));
            }
        };

        match start_db(db, Some(listener)).await {
            Ok(db_mgr) => {
                for (tab_name, _, size) in get_tables(db_mgr).await.unwrap() {
                    println!("tab_name:{tab_name}, size:{size}");
                }
            }
            Err(e) => {
                let _ = s_copy.send(Err(e));
            }
        };
    });
    // 沿用旧版退出条件。没有事务事件时，打印完表后仍会等待监听器。
    r.recv().map_err(|e| e.to_string())?
}

async fn start_db<F>(
    path: String,
    listener: Option<F>,
) -> Result<KVDBManager<usize, CommitLogger>, String>
where
    F: FnMut(
            &KVDBManager<usize, CommitLogger>,
            &Transaction2PcManager<usize, CommitLogger>,
            &mut Vec<KVDBEvent<Guid>>,
        ) + Send
        + Sync
        + 'static,
{
    let builder = MultiTaskRuntimeBuilder::default();
    let rt = builder.build();
    let rt_copy = rt.clone();
    let value = AsyncValue::new();
    let value_copy = value.clone();
    let _ = rt.spawn(async move {
        let path = Path::new(&path);
        let guid_gen = GuidGen::new(run_nanos(), 0);
        let commit_logger_builder =
            CommitLoggerBuilder::new(rt_copy.clone(), path.join("./.commit_log"));
        let commit_logger = commit_logger_builder.build().await.unwrap();

        let tr_mgr = Transaction2PcManager::new(rt_copy.clone(), guid_gen, commit_logger);

        let builder = KVDBManagerBuilder::new(rt_copy.clone(), tr_mgr, path);

        match builder.startup_with_listener(true, listener).await {
            Err(e) => panic!("{e:?}"),
            Ok(db_mgr) => {
                value.set(Ok(db_mgr));
            }
        }
    });
    value_copy.await
}

async fn get_tables(
    db_mgr: KVDBManager<usize, CommitLogger>,
) -> Result<Vec<(Atom, KVTableMeta, usize)>, String> {
    let mut result = vec![];
    let tabs = db_mgr.tables().await;
    let tr = db_mgr
        .transaction(Atom::from("get_tables"), false, 1000, 1000)
        .ok_or_else(|| "transaction error".to_string())?;
    for tab_name in tabs {
        if let Some(meta) = tr.table_meta(tab_name.clone()).await {
            let size = db_mgr.table_record_size(&tab_name).await.unwrap_or(0);
            // 只返回文件表
            if meta.is_persistence() && size > 0 {
                result.push((tab_name.clone(), meta, size));
            }
        }
    }
    Ok(result)
}
