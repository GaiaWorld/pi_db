//! Btree 磁盘回读、范围读取和批量持久化的发布构建基准。
//!
//! 用真实根事务、CommitLogger、Btree 和磁盘文件执行。建表、填充数据和预热在计时外。
//! 点读包含公开接口的处理，范围计时包含创建、消费、释放快照。持久化耗时包括根前导日志
//! 同步、实际写入 redb 以及观测到只写缓存清空。每次测量用独立的进程和文件目录。
//! `regular-range` 和 `quick-range` 单独运行范围读取（range scan）矩阵。

#[path = "../tests/key_version_support/mod.rs"]
mod key_version_support;

use std::{
    env,
    hint::black_box,
    time::{Duration, Instant},
};

use futures::StreamExt;
use pi_async_rt::rt::{multi_thread::MultiTaskRuntime, AsyncRuntime};
use pi_async_transaction::AsyncCommitLog;
use pi_atom::Atom;
use pi_bon::{Encode, WriteBuffer};
use pi_db::{tables::TableKV, utils::CreateTableOptions, Binary, KVDBTableType, KVTableMeta};
use pi_sinfo::EnumType;

use key_version_support::{
    build_database, commit_ordinary, encode_usize, expect_binary, expect_eq, read_only_transaction,
    run_on_runtime, writable_transaction, Fixture, RealTransaction, TempRoot, TestResult,
};

const TABLE: &str = "btree_storage_paths";
const WIDE_KEY_TABLE: &str = "btree_storage_wide_keys";
const WIDE_KEY_ROWS: usize = 512;
const WIDE_KEY_BYTES: usize = 8 * 1024;
const CACHE_BYTES: usize = 4 * 1024 * 1024;
const ROWS: usize = 16_384;
const VALUE_BYTES: usize = 640;
const READ_SAMPLES: usize = 1024;
const SCAN_SAMPLES: usize = 128;
const SCAN_LENGTH: usize = 128;
const RANGE_WARMUP_SAMPLES: usize = 32;
const RANGE_SAMPLES: usize = 384;
const WRITE_ROWS: usize = 2_048;
const WRITE_SAMPLES: usize = 40;
const DRAIN_TIMEOUT: Duration = Duration::from_secs(15);

struct Sample {
    operation: &'static str,
    index: usize,
    items: usize,
    elapsed: Duration,
}

fn main() {
    let (quick_repair, range_only) = match env::args().nth(1).as_deref() {
        None | Some("regular" | "--bench") => (false, false),
        Some("quick") => (true, false),
        Some("regular-range") => (false, true),
        Some("quick-range") => (true, true),
        other => panic!("expected regular, quick, regular-range or quick-range, got {other:?}"),
    };
    let root = TempRoot::new("btree_storage_paths").expect("creating storage benchmark root");
    let root_path = root.path().to_path_buf();
    let samples = run_on_runtime(Duration::from_secs(180), move |rt| async move {
        let fixture = build_database(&rt, &root_path, Duration::ZERO, Duration::ZERO).await?;
        let table = Atom::from(TABLE);
        let keys: Vec<_> = (0..ROWS).map(encode_usize).collect();
        let values: Vec<_> = (0..ROWS)
            .map(|index| encode_payload(index, 0, VALUE_BYTES))
            .collect();
        create_and_populate(
            &rt,
            &fixture,
            &table,
            EnumType::Usize,
            quick_repair,
            &keys,
            &values,
        )
        .await?;

        let capacity = if range_only {
            16 * RANGE_SAMPLES
        } else {
            4 * READ_SAMPLES + 4 * SCAN_SAMPLES + 2 * WRITE_SAMPLES
        };
        let mut samples = Vec::with_capacity(capacity);
        if range_only {
            let reader = read_only_transaction(&fixture.db, "Btree range benchmark reader")?;
            range_matrix_samples(
                &reader,
                &table,
                &keys,
                &values,
                [
                    ["keys_first_forward", "values_first_forward"],
                    ["keys_first_reverse", "values_first_reverse"],
                    ["keys_128_forward", "values_128_forward"],
                    ["keys_128_reverse", "values_128_reverse"],
                ],
                &mut samples,
            )
            .await?;
        } else {
            read_samples(&fixture, &table, &keys, &values, &mut samples).await?;
            write_samples(&rt, &fixture, &table, &mut samples).await?;
            verify_file(&fixture, &table, ROWS + 1).await?;
        }

        // redb 按字节编码范围边界。第二张表把边界放大到 8 KiB，检验复制成本。
        let wide = Atom::from(WIDE_KEY_TABLE);
        let keys: Vec<_> = (0..WIDE_KEY_ROWS)
            .map(|index| encode_payload(index, 0, WIDE_KEY_BYTES))
            .collect();
        create_and_populate(
            &rt,
            &fixture,
            &wide,
            EnumType::Str,
            quick_repair,
            &keys,
            &values[..WIDE_KEY_ROWS],
        )
        .await?;
        let reader = read_only_transaction(&fixture.db, "Btree benchmark wide-key reader")?;
        if range_only {
            range_matrix_samples(
                &reader,
                &wide,
                &keys,
                &values[..WIDE_KEY_ROWS],
                [
                    ["wide_keys_first_forward", "wide_values_first_forward"],
                    ["wide_keys_first_reverse", "wide_values_first_reverse"],
                    ["wide_keys_128_forward", "wide_values_128_forward"],
                    ["wide_keys_128_reverse", "wide_values_128_reverse"],
                ],
                &mut samples,
            )
            .await?;
        } else {
            range_samples(
                &reader,
                &wide,
                &keys,
                &values[..WIDE_KEY_ROWS],
                ["wide_keys_first_forward", "wide_values_128_reverse"],
                &mut samples,
            )
            .await?;
        }
        expect_eq(
            "root WAL appends",
            &fixture.logger.append_total_count(),
            &(if range_only { 4 } else { WRITE_SAMPLES + 4 }),
        )?;
        Ok(samples)
    })
    .expect("Btree storage benchmark must verify real database results");

    println!("quick_repair,operation,sample,items,nanoseconds");
    for sample in samples {
        println!(
            "{quick_repair},{},{},{},{}",
            sample.operation,
            sample.index,
            sample.items,
            sample.elapsed.as_nanos()
        );
    }
}

/// 用普通根事务建表、填充并等待超阈值批次实际移入磁盘。所有装配都在计时外。
async fn create_and_populate(
    rt: &MultiTaskRuntime<()>,
    fixture: &Fixture,
    table: &Atom,
    key_type: EnumType,
    quick_repair: bool,
    keys: &[Binary],
    values: &[Binary],
) -> TestResult {
    expect_eq("population input count", &values.len(), &keys.len())?;
    let ddl = writable_transaction(&fixture.db, "Btree benchmark DDL")?;
    ddl.create_table_with_options(
        table.clone(),
        KVTableMeta::new(KVDBTableType::BtreeOrdTab, true, key_type, EnumType::Str),
        CreateTableOptions::BtreeOrdTab(CACHE_BYTES, false),
        quick_repair,
    )
    .await
    .map_err(|err| format!("Btree benchmark DDL: {err:?}"))?;
    commit_ordinary(&ddl, "Btree benchmark DDL").await?;
    drop(ddl);

    let seed = writable_transaction(&fixture.db, "Btree benchmark population")?;
    let rows = keys
        .iter()
        .zip(values)
        .map(|(key, value)| TableKV::new(table.clone(), key.clone(), Some(value.clone())))
        .collect();
    seed.upsert(rows)
        .await
        .map_err(|err| format!("Btree benchmark population: {err:?}"))?;
    commit_ordinary(&seed, "Btree benchmark population").await?;
    drop(seed);
    wait_for_persistence(rt, fixture, table).await?;
    verify_file(fixture, table, keys.len()).await
}

/// 在和生产相同的只写缓存清理边界观测 redb 已提交。根日志确认由专项集成测试独立核验。
async fn wait_for_persistence(
    rt: &MultiTaskRuntime<()>,
    fixture: &Fixture,
    table: &Atom,
) -> TestResult {
    let deadline = Instant::now() + DRAIN_TIMEOUT;
    loop {
        let cache = fixture.db.table_cache_size(table).await;
        if cache == Some(0) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(format!("Btree persistence deadline: cache={cache:?}"));
        }
        rt.timeout(1).await;
    }
}

/// 只写缓存已清空后核对权威记录数和真实文件，避免采到仅内存发布的快路。
async fn verify_file(fixture: &Fixture, table: &Atom, expected: usize) -> TestResult {
    expect_eq(
        "redb-backed record count",
        &fixture.db.table_record_size(table).await,
        &Some(expected),
    )?;
    let file = fixture
        .db
        .table_path(table)
        .await
        .ok_or("Btree file is missing")?;
    let stat = file
        .metadata()
        .map_err(|err| format!("stat of {file:?}: {err}"))?;
    if stat.len() == 0 || !stat.is_file() {
        return Err(format!("Btree data file is not populated: {file:?}"));
    }
    eprintln!(
        "table={},records={expected},file_bytes={}",
        table.as_str(),
        stat.len()
    );
    Ok(())
}

async fn read_samples(
    fixture: &Fixture,
    table: &Atom,
    keys: &[Binary],
    values: &[Binary],
    samples: &mut Vec<Sample>,
) -> TestResult {
    let reader = read_only_transaction(&fixture.db, "Btree benchmark reader")?;
    let missing = encode_usize(ROWS);
    for (key, expected) in keys[..64].iter().zip(values) {
        let warm = reader
            .query(vec![TableKV::new(table.clone(), key.clone(), None)])
            .await;
        expect_eq("warm point query slots", &warm.len(), &1)?;
        expect_binary("warm point value", warm[0].as_ref(), Some(expected))?;
        fixture
            .db
            .query_with_version(table.clone(), key.clone())
            .await
            .map_err(|err| format!("warming versioned query: {err:?}"))?;
    }
    fixture
        .db
        .query_with_version(table.clone(), missing.clone())
        .await
        .map_err(|err| format!("warming missing query: {err:?}"))?;
    for sample in 0..READ_SAMPLES {
        for (label, index) in [
            ("query_hot", sample % 64),
            ("query_spread", (sample * 1549) % ROWS),
        ] {
            let input = vec![TableKV::new(table.clone(), keys[index].clone(), None)];
            let start = Instant::now();
            let observed = black_box(reader.query(input).await);
            let elapsed = start.elapsed();
            expect_eq(label, &observed.len(), &1)?;
            expect_binary(label, observed[0].as_ref(), Some(&values[index]))?;
            samples.push(Sample {
                operation: label,
                index: sample,
                items: 1,
                elapsed,
            });
        }

        for (label, key, expected) in [
            (
                "version_hot",
                &keys[sample % 64],
                Some(&values[sample % 64]),
            ),
            ("version_missing", &missing, None),
        ] {
            let start = Instant::now();
            let (value, _) = black_box(
                fixture
                    .db
                    .query_with_version(table.clone(), key.clone())
                    .await,
            )
            .map_err(|err| format!("{label}: {err:?}"))?;
            let elapsed = start.elapsed();
            expect_binary(label, value.as_ref(), expected)?;
            samples.push(Sample {
                operation: label,
                index: sample,
                items: 1,
                elapsed,
            });
        }
    }

    range_samples(
        &reader,
        table,
        keys,
        values,
        ["keys_first_forward", "values_128_reverse"],
        samples,
    )
    .await
}

/// 分开测量包含起始键的正序首项与倒序连续消费，计时段包含释放借用范围。
async fn range_samples(
    reader: &RealTransaction,
    table: &Atom,
    keys: &[Binary],
    values: &[Binary],
    labels: [&'static str; 2],
    samples: &mut Vec<Sample>,
) -> TestResult {
    for sample in 0..SCAN_SAMPLES {
        let middle = keys.len() / 2;
        let index = middle + (sample * 29) % middle;
        let boundary = Some(keys[index].clone());
        let start = Instant::now();
        let mut stream = reader
            .keys(table.clone(), boundary.clone(), false)
            .await
            .ok_or("Btree benchmark keys stream missing")?;
        let first = black_box(stream.next().await);
        drop(stream);
        let elapsed = start.elapsed();
        expect_binary(
            "bounded forward first key",
            first.as_ref(),
            Some(&keys[index]),
        )?;
        samples.push(Sample {
            operation: labels[0],
            index: sample,
            items: 1,
            elapsed,
        });

        let mut observed = Vec::with_capacity(SCAN_LENGTH);
        let start = Instant::now();
        let mut stream = reader
            .values(table.clone(), boundary, true)
            .await
            .ok_or("Btree benchmark values stream missing")?;
        for _ in 0..SCAN_LENGTH {
            observed.push(black_box(
                stream.next().await.ok_or("Btree range ended early")?,
            ));
        }
        drop(stream);
        let elapsed = start.elapsed();
        for (offset, (key, value)) in observed.iter().enumerate() {
            expect_binary(
                "bounded reverse key",
                Some(key),
                Some(&keys[index - offset]),
            )?;
            expect_binary(
                "bounded reverse value",
                Some(value),
                Some(&values[index - offset]),
            )?;
        }
        samples.push(Sample {
            operation: labels[1],
            index: sample,
            items: SCAN_LENGTH,
            elapsed,
        });
    }
    Ok(())
}

/// REDB-5-RANGE。两种流和方向均测量首项及跨页的连续 128 项。
/// 样本含打开、消费和释放范围读取（range scan），逐项值校验和预热在计时外。
async fn range_matrix_samples(
    reader: &RealTransaction,
    table: &Atom,
    keys: &[Binary],
    values: &[Binary],
    labels: [[&'static str; 2]; 4],
    samples: &mut Vec<Sample>,
) -> TestResult {
    let margin = SCAN_LENGTH - 1;
    for sample in 0..RANGE_WARMUP_SAMPLES + RANGE_SAMPLES {
        let index = margin + (sample * 29) % (keys.len() - 2 * margin);
        for ((descending, count), [keys_label, values_label]) in [
            (false, 1),
            (true, 1),
            (false, SCAN_LENGTH),
            (true, SCAN_LENGTH),
        ]
        .into_iter()
        .zip(labels)
        {
            let boundary = Some(keys[index].clone());
            let key_boundary = boundary.clone();
            let mut actual_keys = Vec::with_capacity(count);
            let mut actual_values = Vec::with_capacity(count);
            let start = Instant::now();
            let mut stream = reader
                .keys(table.clone(), key_boundary, descending)
                .await
                .ok_or("Btree benchmark keys stream missing")?;
            for _ in 0..count {
                let key = stream.next().await.ok_or("Btree keys range ended early")?;
                actual_keys.push(black_box(key));
            }
            drop(stream);
            let keys_elapsed = start.elapsed();

            let start = Instant::now();
            let mut stream = reader
                .values(table.clone(), boundary, descending)
                .await
                .ok_or("Btree benchmark values stream missing")?;
            for _ in 0..count {
                let value = stream.next().await.ok_or("Btree values range ended early")?;
                actual_values.push(black_box(value));
            }
            drop(stream);
            let values_elapsed = start.elapsed();

            for (offset, (key, (value_key, value))) in
                actual_keys.iter().zip(&actual_values).enumerate()
            {
                let expected = if descending { index - offset } else { index + offset };
                expect_binary(keys_label, Some(key), Some(&keys[expected]))?;
                expect_binary(values_label, Some(value_key), Some(&keys[expected]))?;
                expect_binary(values_label, Some(value), Some(&values[expected]))?;
            }
            if sample >= RANGE_WARMUP_SAMPLES {
                for (operation, elapsed) in
                    [(keys_label, keys_elapsed), (values_label, values_elapsed)]
                {
                    samples.push(Sample {
                        operation,
                        index: sample - RANGE_WARMUP_SAMPLES,
                        items: count,
                        elapsed,
                    });
                }
            }
        }
    }
    Ok(())
}

/// 每批超过生产的 1 MiB 收集阈值，测量调用返回与实际数据持久化两个时点。
async fn write_samples(
    rt: &MultiTaskRuntime<()>,
    fixture: &Fixture,
    table: &Atom,
    samples: &mut Vec<Sample>,
) -> TestResult {
    for sample in 0..WRITE_SAMPLES {
        let transaction = writable_transaction(&fixture.db, "Btree benchmark replace batch")?;
        let new_key = encode_usize(ROWS + sample);
        let new_value = encode_payload(ROWS + sample, sample, VALUE_BYTES);
        if sample > 0 {
            let previous_key = encode_usize(ROWS + sample - 1);
            let old_value = transaction
                .delete(vec![TableKV::new(table.clone(), previous_key, None)])
                .await
                .map_err(|err| format!("deleting last marker: {err:?}"))?;
            expect_eq("marker delete slots", &old_value.len(), &1)?;
            expect_binary(
                "marker old value",
                old_value[0].as_ref(),
                Some(&encode_payload(ROWS + sample - 1, sample - 1, VALUE_BYTES)),
            )?;
        }

        let mut actions: Vec<_> = (0..WRITE_ROWS)
            .map(|index| {
                TableKV::new(
                    table.clone(),
                    encode_usize(index),
                    Some(encode_payload(index, sample + 1, VALUE_BYTES)),
                )
            })
            .collect();
        actions.push(TableKV::new(
            table.clone(),
            new_key.clone(),
            Some(new_value.clone()),
        ));
        transaction
            .upsert(actions)
            .await
            .map_err(|err| format!("Btree write batch: {err:?}"))?;

        let start = Instant::now();
        commit_ordinary(&transaction, "Btree benchmark replace batch").await?;
        let committed = start.elapsed();
        wait_for_persistence(rt, fixture, table).await?;
        let persisted = start.elapsed();
        drop(transaction);

        let (value, _) = fixture
            .db
            .query_with_version(table.clone(), new_key)
            .await
            .map_err(|err| format!("verifying fresh marker after persistence: {err:?}"))?;
        expect_binary("persisted batch marker", value.as_ref(), Some(&new_value))?;
        if sample > 0 {
            let (value, _) = fixture
                .db
                .query_with_version(table.clone(), encode_usize(ROWS + sample - 1))
                .await
                .map_err(|err| format!("verifying deleted marker after persistence: {err:?}"))?;
            expect_binary("persisted marker removal", value.as_ref(), None)?;
        }

        let index = (sample * 47) % WRITE_ROWS;
        let (value, _) = fixture
            .db
            .query_with_version(table.clone(), encode_usize(index))
            .await
            .map_err(|err| format!("verifying a replaced value after persistence: {err:?}"))?;
        expect_binary(
            "persisted batch replacement",
            value.as_ref(),
            Some(&encode_payload(index, sample + 1, VALUE_BYTES)),
        )?;
        let actions = WRITE_ROWS + 1 + usize::from(sample > 0);
        samples.push(Sample {
            operation: "root_prepare_commit",
            index: sample,
            items: actions,
            elapsed: committed,
        });
        samples.push(Sample {
            operation: "data_persisted",
            index: sample,
            items: actions,
            elapsed: persisted,
        });
    }
    Ok(())
}

fn encode_payload(index: usize, epoch: usize, length: usize) -> Binary {
    let mut value = format!("{index:05}:{epoch:03}:");
    value.extend(std::iter::repeat('x').take(length - value.len()));
    let mut buffer = WriteBuffer::new();
    value.encode(&mut buffer);
    Binary::new(buffer.bytes)
}
