//! 对 pi_db 的 $default 做无范围边界的全表扫描，不解码或重编码 BON。
use anyhow::{Result, ensure};
use redb::ReadableDatabase;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Digest {
    pub count: u64,
    pub hash: blake3::Hash,
}

impl Digest {
    pub fn verify(self, actual: Self) -> Result<()> {
        ensure!(
            self.count == actual.count,
            "记录数不一致，升级前 {}，当前 {}",
            self.count,
            actual.count
        );
        ensure!(
            self.hash == actual.hash,
            "键值二进制摘要不一致，升级前 {}，当前 {}",
            self.hash,
            actual.hash
        );
        Ok(())
    }
}

fn add_row(hash: &mut blake3::Hasher, key: &[u8], value: &[u8]) {
    for field in [key, value] {
        hash.update(&(field.len() as u64).to_le_bytes());
        hash.update(field);
    }
}

// 对应 pi_db::Binary 的变长布局和持久化类型名。仅借用页内字节，避免逐条分配。
#[derive(Debug)]
struct Binary;

macro_rules! scan {
    ($engine:ident, $name:ident) => {
        impl $engine::Value for Binary {
            type SelfType<'a> = &'a [u8];
            type AsBytes<'a> = &'a [u8];

            fn fixed_width() -> Option<usize> {
                None
            }
            fn type_name() -> $engine::TypeName {
                $engine::TypeName::new("Binary")
            }
            fn from_bytes<'a>(data: &'a [u8]) -> Self::SelfType<'a>
            where
                Self: 'a,
            {
                data
            }
            fn as_bytes<'a, 'b: 'a>(value: &'a Self::SelfType<'b>) -> Self::AsBytes<'a>
            where
                Self: 'b,
            {
                value
            }
        }

        impl $engine::Key for Binary {
            // iter() 按物理树序遍历，不调用比较器。此私有视图不得用于 BON 点查、范围定位或写入。
            fn compare(left: &[u8], right: &[u8]) -> std::cmp::Ordering {
                left.cmp(right)
            }
        }

        fn $name(tx: $engine::ReadTransaction) -> Result<Digest> {
            use $engine::{ReadableTable, ReadableTableMetadata, TableDefinition, TableHandle};
            ensure!(
                tx.list_multimap_tables()?.next().is_none(),
                "严格检查不支持多值表"
            );
            let mut tables = tx.list_tables()?;
            let mut hash = blake3::Hasher::new();
            let mut count = 0;
            // pi_db 新建空表时可能尚未创建 $default。将缺表和存在的空表分开编码。
            if let Some(handle) = tables.next() {
                ensure!(
                    handle.name() == "$default" && tables.next().is_none(),
                    "严格检查仅支持 pi_db 的单张 $default 表"
                );
                let table = tx.open_table(TableDefinition::<Binary, Binary>::new("$default"))?;
                hash.update(b"$default");
                for row in table.iter()? {
                    let (key, value) = row?;
                    add_row(&mut hash, key.value(), value.value());
                    count += 1;
                }
                ensure!(table.len()? == count, "实际遍历记录数与表内记录数不一致");
            }
            Ok(Digest {
                count,
                hash: hash.finalize(),
            })
        }
    };
}
scan!(redb_v2, scan_v2);
scan!(redb, scan_v3);

pub fn before(db: &redb_v2::Database) -> Result<Digest> {
    scan_v2(db.begin_read()?)
}

pub fn after(db: &redb::ReadOnlyDatabase) -> Result<Digest> {
    scan_v3(db.begin_read()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn length_prefixes_distinguish_key_and_value_boundaries() {
        let mut a = blake3::Hasher::new();
        let mut b = blake3::Hasher::new();
        add_row(&mut a, b"a", b"bc");
        add_row(&mut b, b"ab", b"c");
        assert_ne!(a.finalize(), b.finalize());
    }

    use crate::{Mode, Pending, marker_path, preflight, upgrade, write_marker};
    use tempfile::tempdir;

    #[test]
    fn strict_retries_use_the_original_binary_baseline() -> Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("table.dat");
        let mut db = redb_v2::Database::create(&path)?;
        let tx = db.begin_write()?;
        let def = redb_v2::TableDefinition::<Binary, Binary>::new("$default");
        tx.open_table(def)?
            .insert([16u8].as_slice(), b"abc\0".as_slice())?;
        tx.commit()?;
        let saved = before(&db)?;
        assert_eq!(saved.count, 1);
        write_marker(&path, Pending::Strict(saved))?;
        db.upgrade()?;
        drop(db);

        // 模拟转换后退出，随后另一事务合法写入。redb 自身的页校验仍能通过。
        let def = redb::TableDefinition::<Binary, Binary>::new("$default");
        let change = |key: u8, value: Option<&[u8]>| -> Result<()> {
            let db = redb::Database::open(&path)?;
            let tx = db.begin_write()?;
            {
                let mut table = tx.open_table(def)?;
                if let Some(value) = value {
                    table.insert([key].as_slice(), value)?;
                } else {
                    table.remove([key].as_slice())?;
                }
            }
            tx.commit()?;
            db.close()?;
            Ok(())
        };
        let retry = || {
            let tasks = preflight(vec![path.clone()], None, false, Mode::Strict)?;
            upgrade(&tasks[0], None, Mode::Strict)
        };
        change(16, Some(b"abc\x01"))?;
        assert!(
            retry()
                .err()
                .unwrap()
                .to_string()
                .contains("二进制摘要不一致")
        );
        assert!(marker_path(&path).exists());
        for mode in [Mode::Fast, Mode::Basic] {
            assert!(preflight(vec![path.clone()], None, false, mode).is_err());
        }
        change(17, Some(b"x"))?;
        assert!(retry().err().unwrap().to_string().contains("记录数不一致"));
        change(17, None)?;
        change(16, Some(b"abc\0"))?;
        assert_eq!(retry()?.digest, Some(saved));
        assert!(!marker_path(&path).exists());
        Ok(())
    }

    #[test]
    fn strict_scans_populated_binary_table_before_and_after() -> Result<()> {
        let dir = tempdir()?;
        let path = dir.path().join("table.dat");
        let db = redb_v2::Database::create(&path)?;
        let tx = db.begin_write()?;
        let mut hash = blake3::Hasher::new();
        hash.update(b"$default");
        {
            let mut table =
                tx.open_table(redb_v2::TableDefinition::<Binary, Binary>::new("$default"))?;
            for n in 0..1024u32 {
                let key = n.to_be_bytes();
                let value = n.to_le_bytes();
                table.insert(key.as_slice(), value.as_slice())?;
                add_row(&mut hash, &key, &value);
            }
        }
        tx.commit()?;
        drop(db);
        let tasks = preflight(vec![path.clone()], None, false, Mode::Strict)?;
        let timings = upgrade(&tasks[0], None, Mode::Strict)?;
        assert_eq!(
            timings.digest,
            Some(Digest {
                count: 1024,
                hash: hash.finalize()
            })
        );
        assert!(!marker_path(&path).exists());
        Ok(())
    }
}
