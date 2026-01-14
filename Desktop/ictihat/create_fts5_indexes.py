"""
Eksik FTS5 tablolarını oluştur ve mevcut kararları indeksle
"""
import sqlite3
from pathlib import Path
from typing import Tuple
import sys

# FTS5 desteğini kontrol et
FTS5_AVAILABLE = False
try:
    test_conn = sqlite3.connect(":memory:")
    test_conn.execute("CREATE VIRTUAL TABLE test_fts USING fts5(content)")
    test_conn.execute("INSERT INTO test_fts VALUES ('test')")
    result = test_conn.execute("SELECT * FROM test_fts WHERE test_fts MATCH 'test'").fetchone()
    test_conn.close()
    FTS5_AVAILABLE = True
except Exception:
    FTS5_AVAILABLE = False

# Veritabanı dizini
DB_BASE_PATH = r"P:\EVG_data\istinaf"

def check_fts5_status(db_path: Path) -> Tuple[bool, bool, int, int]:
    """
    FTS5 durumunu kontrol et
    Returns: (fts5_exists, fts5_working, decisions_count, fts5_count)
    """
    try:
        conn = sqlite3.connect(str(db_path), timeout=5.0)
        cursor = conn.cursor()
        
        # Decisions tablosundaki kayıt sayısı
        cursor.execute("SELECT COUNT(*) FROM decisions")
        decisions_count = cursor.fetchone()[0]
        
        # FTS5 tablosu var mı?
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='decisions_fts'")
        fts5_exists = cursor.fetchone() is not None
        
        fts5_working = False
        fts5_count = 0
        
        if fts5_exists:
            try:
                cursor.execute("SELECT COUNT(*) FROM decisions_fts")
                fts5_count = cursor.fetchone()[0]
                fts5_working = True
            except:
                fts5_working = False
        
        conn.close()
        return (fts5_exists, fts5_working, decisions_count, fts5_count)
    except Exception as e:
        return (False, False, 0, 0)

def create_fts5_for_db(db_path: Path) -> Tuple[bool, str, int]:
    """
    FTS5 tablosunu oluştur ve mevcut kararları indeksle
    Returns: (success, message, indexed_count)
    """
    if not FTS5_AVAILABLE:
        return False, "FTS5 desteği Python sqlite3 modülünde yok", 0
    
    try:
        conn = sqlite3.connect(str(db_path), timeout=30.0)
        cursor = conn.cursor()
        
        # Mevcut karar sayısı
        cursor.execute("SELECT COUNT(*) FROM decisions")
        total_decisions = cursor.fetchone()[0]
        
        if total_decisions == 0:
            conn.close()
            return True, "Veritabanı boş, FTS5 gerekmiyor", 0
        
        # FTS5 tablosu var mı kontrol et
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='decisions_fts'")
        fts5_exists = cursor.fetchone() is not None
        
        # Eğer varsa ve çalışmıyorsa sil
        if fts5_exists:
            try:
                cursor.execute("SELECT COUNT(*) FROM decisions_fts")
                fts5_count = cursor.fetchone()[0]
                if fts5_count == total_decisions:
                    conn.close()
                    return True, f"FTS5 zaten mevcut ve tam ({fts5_count} kayıt)", fts5_count
            except:
                # FTS5 bozuk, sil
                cursor.execute("DROP TRIGGER IF EXISTS decisions_ai")
                cursor.execute("DROP TRIGGER IF EXISTS decisions_au")
                cursor.execute("DROP TRIGGER IF EXISTS decisions_ad")
                cursor.execute("DROP TABLE IF EXISTS decisions_fts")
                conn.commit()
        
        # WAL checkpoint yap
        try:
            cursor.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            conn.commit()
        except:
            pass
        
        # FTS5 tablosunu oluştur
        cursor.execute("""
            CREATE VIRTUAL TABLE decisions_fts USING fts5(
                title,
                content,
                content=decisions,
                content_rowid=id,
                tokenize='unicode61'
            )
        """)
        conn.commit()
        
        # Test et
        cursor.execute("SELECT COUNT(*) FROM decisions_fts LIMIT 1")
        cursor.fetchone()
        
        # Mevcut kararları FTS5'e ekle
        cursor.execute("SELECT id, title, content FROM decisions")
        rows = cursor.fetchall()
        
        indexed_count = 0
        batch_size = 100
        for i in range(0, len(rows), batch_size):
            batch = rows[i:i+batch_size]
            for row in batch:
                try:
                    cursor.execute("""
                        INSERT INTO decisions_fts(rowid, title, content) 
                        VALUES (?, ?, ?)
                    """, (row[0], row[1] or '', row[2] or ''))
                    indexed_count += 1
                except Exception as e:
                    # Duplicate veya diğer hatalar - atla
                    pass
            
            conn.commit()
        
        # Trigger'ları oluştur
        cursor.execute("""
            CREATE TRIGGER IF NOT EXISTS decisions_ai AFTER INSERT ON decisions BEGIN
                INSERT INTO decisions_fts(rowid, title, content) 
                VALUES (new.id, new.title, new.content);
            END
        """)
        cursor.execute("""
            CREATE TRIGGER IF NOT EXISTS decisions_au AFTER UPDATE ON decisions BEGIN
                UPDATE decisions_fts 
                SET title = new.title, content = new.content 
                WHERE rowid = new.id;
            END
        """)
        conn.commit()
        
        # Son test
        cursor.execute("SELECT COUNT(*) FROM decisions_fts")
        final_count = cursor.fetchone()[0]
        
        conn.close()
        
        if final_count == total_decisions:
            return True, f"FTS5 oluşturuldu ve {indexed_count} kayıt indekslendi", indexed_count
        else:
            return True, f"FTS5 oluşturuldu ama eksik kayıt var ({final_count}/{total_decisions})", indexed_count
            
    except Exception as e:
        try:
            conn.close()
        except:
            pass
        return False, f"Hata: {e}", 0

def main():
    print("=" * 70)
    print("Eksik FTS5 Tablolarını Oluştur ve Mevcut Kararları İndeksle")
    print("=" * 70)
    
    if not FTS5_AVAILABLE:
        print("\n❌ FTS5 desteği Python sqlite3 modülünde yok!")
        print("   Python'ı FTS5 desteği ile derlemeniz gerekiyor.")
        return
    
    db_path = Path(DB_BASE_PATH)
    
    if not db_path.exists():
        print(f"\n❌ Dizin bulunamadı: {DB_BASE_PATH}")
        return
    
    # Tüm decisions.db dosyalarını bul
    db_files = list(db_path.glob("**/decisions.db"))
    
    if not db_files:
        print(f"\n❌ Veritabanı dosyası bulunamadı")
        return
    
    print(f"\n📊 {len(db_files)} veritabanı dosyası bulundu")
    print("\n🔍 FTS5 durumu kontrol ediliyor...\n")
    
    # Durum kontrolü
    needs_fts5 = []
    has_fts5 = []
    empty_dbs = []
    error_dbs = []
    
    for db_file in db_files:
        rel_path = db_file.relative_to(db_path)
        fts5_exists, fts5_working, decisions_count, fts5_count = check_fts5_status(db_file)
        
        if decisions_count == 0:
            empty_dbs.append((rel_path, decisions_count))
        elif not fts5_exists or not fts5_working or fts5_count < decisions_count:
            needs_fts5.append((db_file, rel_path, decisions_count, fts5_count))
        else:
            has_fts5.append((rel_path, decisions_count, fts5_count))
    
    # Özet
    print("=" * 70)
    print("ÖZET")
    print("=" * 70)
    print(f"✅ FTS5 mevcut ve tam: {len(has_fts5)} dosya")
    print(f"⚠️  FTS5 eksik veya bozuk: {len(needs_fts5)} dosya")
    print(f"📭 Boş veritabanları: {len(empty_dbs)} dosya")
    
    if has_fts5:
        print(f"\n✅ FTS5 mevcut dosyalar (ilk 10):")
        for rel_path, dec_count, fts5_count in has_fts5[:10]:
            print(f"  {dec_count:>6} karar - {rel_path}")
        if len(has_fts5) > 10:
            print(f"  ... ve {len(has_fts5) - 10} dosya daha")
    
    if needs_fts5:
        print(f"\n⚠️  FTS5 eksik dosyalar:")
        for db_file, rel_path, dec_count, fts5_count in needs_fts5[:10]:
            status = "yok" if fts5_count == 0 else f"eksik ({fts5_count}/{dec_count})"
            print(f"  {dec_count:>6} karar - {rel_path} (FTS5: {status})")
        if len(needs_fts5) > 10:
            print(f"  ... ve {len(needs_fts5) - 10} dosya daha")
    
    # FTS5 oluşturma
    if needs_fts5:
        print(f"\n" + "=" * 70)
        print(f"FTS5 OLUŞTURMA İŞLEMİ")
        print("=" * 70)
        
        response = input(f"\n{len(needs_fts5)} dosya için FTS5 oluşturulsun mu? (e/h): ")
        if response.lower() != 'e':
            print("İşlem iptal edildi.")
            return
        
        print(f"\n🔧 FTS5 oluşturuluyor...\n")
        
        success_count = 0
        failed_count = 0
        total_indexed = 0
        
        for i, (db_file, rel_path, dec_count, fts5_count) in enumerate(needs_fts5, 1):
            print(f"[{i}/{len(needs_fts5)}] {rel_path}")
            print(f"  📊 {dec_count} karar var, FTS5 oluşturuluyor...")
            
            success, message, indexed = create_fts5_for_db(db_file)
            
            if success:
                print(f"  ✅ {message}")
                success_count += 1
                total_indexed += indexed
            else:
                print(f"  ❌ {message}")
                failed_count += 1
        
        print("\n" + "=" * 70)
        print("SONUÇ")
        print("=" * 70)
        print(f"✅ Başarılı: {success_count} dosya")
        print(f"❌ Başarısız: {failed_count} dosya")
        print(f"📊 Toplam indekslenen kayıt: {total_indexed:,}")
    else:
        print(f"\n✅ Tüm dosyalarda FTS5 mevcut!")
    
    print(f"\n📝 İşlem tamamlandı.")

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⚠ Script kullanıcı tarafından durduruldu!")
    except Exception as e:
        print(f"\n❌ Hata: {e}")
        import traceback
        traceback.print_exc()

