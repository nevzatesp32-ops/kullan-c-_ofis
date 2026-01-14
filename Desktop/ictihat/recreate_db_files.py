"""Veritabanı dosyalarını yeniden oluştur (kilidi temizle)"""
import sqlite3
import shutil
from pathlib import Path
from datetime import datetime

DB_BASE_PATH = r"P:\EVG_data\istinaf"

ERROR_DBS = [
    "Bölge Adliye Mahkemesi/Ankara Bölge Adliye Mahkemesi/21. Hukuk Dairesi/decisions.db",
    "Bölge Adliye Mahkemesi/İstanbul Bölge Adliye Mahkemesi/14. Hukuk Dairesi/decisions.db",
    "Bölge Adliye Mahkemesi/İzmir Bölge Adliye Mahkemesi/11. Hukuk Dairesi/decisions.db"
]

def recreate_db(db_path: Path):
    """Veritabanını yedekle ve yeniden oluştur"""
    print(f"\n{'='*70}")
    print(f"İşlem: {db_path.relative_to(Path(DB_BASE_PATH))}")
    print(f"{'='*70}")
    
    if not db_path.exists():
        print("❌ Dosya bulunamadı!")
        return False, "Dosya yok"
    
    # Yedek oluştur
    backup_path = db_path.with_suffix(f".db.backup_{datetime.now().strftime('%Y%m%d_%H%M%S')}")
    try:
        shutil.copy2(db_path, backup_path)
        print(f"✓ Yedek oluşturuldu: {backup_path.name}")
    except Exception as e:
        print(f"⚠ Yedek oluşturulamadı: {e}")
        backup_path = None
    
    try:
        # Verileri oku
        conn = sqlite3.connect(str(db_path), timeout=10.0)
        cursor = conn.cursor()
        
        cursor.execute("SELECT id, title, url, content, metadata_json, legislation_json, created_at FROM decisions")
        rows = cursor.fetchall()
        
        decisions_count = len(rows)
        print(f"✓ {decisions_count} karar okundu")
        
        conn.close()
        
        # Dosyayı sil
        try:
            db_path.unlink()
            print("✓ Eski dosya silindi")
        except Exception as e:
            print(f"⚠ Dosya silinemedi (kilitli olabilir): {e}")
            # Dosya kilitliyse, yeniden oluşturmayı atla
            return False, "Dosya kilitli, silinemiyor"
        
        # Yeni dosya oluştur
        new_conn = sqlite3.connect(str(db_path), timeout=10.0)
        new_cursor = new_conn.cursor()
        
        # Tabloyu oluştur
        new_cursor.execute("""
            CREATE TABLE decisions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                url TEXT UNIQUE NOT NULL,
                content TEXT,
                metadata_json TEXT,
                legislation_json TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        new_cursor.execute("CREATE INDEX idx_url ON decisions(url)")
        new_cursor.execute("CREATE INDEX idx_created_at ON decisions(created_at)")
        
        # Verileri ekle
        for row in rows:
            new_cursor.execute("""
                INSERT INTO decisions (id, title, url, content, metadata_json, legislation_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, row)
        
        new_conn.commit()
        print(f"✓ {decisions_count} karar yeni dosyaya eklendi")
        
        # FTS5 oluştur
        new_cursor.execute("""
            CREATE VIRTUAL TABLE decisions_fts USING fts5(
                title,
                content,
                content=decisions,
                content_rowid=id,
                tokenize='unicode61'
            )
        """)
        new_conn.commit()
        
        # FTS5'e verileri ekle
        indexed_count = 0
        for row in rows:
            try:
                new_cursor.execute("""
                    INSERT INTO decisions_fts(rowid, title, content) 
                    VALUES (?, ?, ?)
                """, (row[0], row[1] or '', row[2] or ''))
                indexed_count += 1
            except Exception:
                pass
        
        new_conn.commit()
        print(f"✓ {indexed_count} karar FTS5'e indekslendi")
        
        # Trigger'ları oluştur
        new_cursor.execute("""
            CREATE TRIGGER decisions_ai AFTER INSERT ON decisions BEGIN
                INSERT INTO decisions_fts(rowid, title, content) 
                VALUES (new.id, new.title, new.content);
            END
        """)
        new_cursor.execute("""
            CREATE TRIGGER decisions_au AFTER UPDATE ON decisions BEGIN
                UPDATE decisions_fts 
                SET title = new.title, content = new.content 
                WHERE rowid = new.id;
            END
        """)
        new_cursor.execute("""
            CREATE TRIGGER decisions_ad AFTER DELETE ON decisions BEGIN
                DELETE FROM decisions_fts WHERE rowid = old.id;
            END
        """)
        new_conn.commit()
        
        # Test
        new_cursor.execute("SELECT COUNT(*) FROM decisions")
        final_count = new_cursor.fetchone()[0]
        
        new_cursor.execute("SELECT COUNT(*) FROM decisions_fts")
        fts5_count = new_cursor.fetchone()[0]
        
        # Arama testi
        new_cursor.execute("""
            SELECT COUNT(*) 
            FROM decisions d
            JOIN decisions_fts fts ON d.id = fts.rowid
            WHERE decisions_fts MATCH 'karar'
        """)
        search_count = new_cursor.fetchone()[0]
        
        new_conn.close()
        
        if final_count == decisions_count and fts5_count == decisions_count:
            print(f"✓ Test başarılı: {final_count} decisions, {fts5_count} FTS5, {search_count} arama sonucu")
            if backup_path:
                backup_path.unlink()
                print(f"✓ Yedek dosya silindi")
            return True, f"{decisions_count} karar başarıyla yeniden oluşturuldu"
        else:
            return False, f"Sayılar uyuşmuyor: {final_count}/{decisions_count} decisions, {fts5_count}/{decisions_count} FTS5"
            
    except Exception as e:
        print(f"❌ Hata: {e}")
        import traceback
        traceback.print_exc()
        
        # Hata durumunda yedeği geri yükle
        if backup_path and backup_path.exists():
            try:
                shutil.copy2(backup_path, db_path)
                print(f"✓ Yedekten geri yüklendi")
            except:
                pass
        
        return False, f"Hata: {e}"

def main():
    """Ana fonksiyon"""
    print("=" * 70)
    print("VERİTABANI DOSYALARINI YENİDEN OLUŞTURMA")
    print("=" * 70)
    print("\n⚠️  UYARI: Bu işlem veritabanı dosyalarını silip yeniden oluşturacak!")
    print("    Yedekler otomatik oluşturulacak.\n")
    
    db_files = []
    for rel_path in ERROR_DBS:
        db_path = Path(DB_BASE_PATH) / rel_path
        if db_path.exists():
            db_files.append((db_path, rel_path))
            print(f"✓ Bulundu: {rel_path}")
        else:
            print(f"✗ Bulunamadı: {rel_path}")
    
    if not db_files:
        print("\n❌ Hiçbir dosya bulunamadı!")
        return
    
    print(f"\n📋 Toplam {len(db_files)} dosya yeniden oluşturulacak\n")
    print("=" * 70)
    response = input("Devam etmek istiyor musunuz? (e/h): ").strip().lower()
    
    if response != 'e':
        print("İşlem iptal edildi.")
        return
    
    print("\n🔧 Yeniden oluşturma işlemi başlatılıyor...\n")
    
    success_count = 0
    fail_count = 0
    
    for db_path, rel_path in db_files:
        success, message = recreate_db(db_path)
        if success:
            print(f"  ✅ {message}")
            success_count += 1
        else:
            print(f"  ❌ {message}")
            fail_count += 1
    
    print("\n" + "=" * 70)
    print("YENİDEN OLUŞTURMA SONUÇLARI")
    print("=" * 70)
    print(f"✅ Başarılı: {success_count}")
    print(f"❌ Başarısız: {fail_count}")
    print("=" * 70)

if __name__ == "__main__":
    main()

