"""
Modüler Yargıtay Scraper - Test Script
Oluşturulan modülleri test eder
"""
import threading
import tempfile

# Modülleri import et
from yargitay_config import get_env_var
from yargitay_pcloud import PCloudClient
from yargitay_database import DatabaseManager
from yargitay_scraper import YargitayScraper


def main():
    print("\n" + "=" * 50)
    print("Modüler Yargıtay Scraper - Test")
    print("=" * 50)
    
    # Shared resources
    print_lock = threading.Lock()
    temp_dir = tempfile.gettempdir()
    base_url = "https://karararama.yargitay.gov.tr"
    pcloud_base_path = "EVG_data/yargitay"
    
    print("\n✅ Modüller başarıyla import edildi!")
    
    # pCloud client
    print("\n📦 pCloud Client oluşturuluyor...")
    pcloud_client = PCloudClient(temp_dir, print_lock)
    print(f"   - Enabled: {pcloud_client.pcloud_enabled}")
    print(f"   - Data Center: {pcloud_client.pcloud_data_center}")
    print(f"   - Base Path: {pcloud_client.pcloud_base_path}")
    
    # Database manager
    print("\n💾 Database Manager oluşturuluyor...")
    db_manager = DatabaseManager(pcloud_client, temp_dir, pcloud_base_path, print_lock)
    print(f"   - Temp Dir: {db_manager.temp_dir}")
    print(f"   - pCloud Base Path: {db_manager.pcloud_base_path}")
    
    # Scraper
    print("\n🔍 Scraper oluşturuluyor...")
    scraper = YargitayScraper(base_url, print_lock)
    print(f"   - Base URL: {scraper.base_url}")
    print(f"   - Session aktif: {scraper.session is not None}")
    
    # Test arama
    print("\n" + "=" * 50)
    test_query = input("Test sorgusu girin (varsayılan 'karar'): ").strip() or "karar"
    
    print(f"\n🔍 Test arama yapılıyor: '{test_query}'...")
    counters = scraper.search(test_query)
    
    if counters:
        print(f"\n✅ Arama başarılı!")
        print(f"   - Toplam: {counters.get('total', 0):,}")
        print(f"   - Filtrelenmiş: {counters.get('filtered', 0):,}")
        
        # İlk sayfayı çek
        print(f"\n📄 İlk sayfa çekiliyor...")
        json_response = scraper.get_search_results(test_query, page=1, page_size=5)
        
        if json_response:
            results, total, filtered = scraper.parse_results(json_response)
            print(f"\n✅ {len(results)} karar bulundu:")
            
            for i, result in enumerate(results[:3], 1):
                print(f"\n{i}. {result['title'][:100]}...")
                print(f"   - URL: {result['url'][:80]}...")
                print(f"   - Daire: {result['daire']}")
        else:
            print("  ⚠ Sonuç çekilemedi")
    else:
        print("  ✗ Arama başarısız")
    
    print("\n" + "=" * 50)
    print("✅ Test tamamlandı!")
    print("\nModüler yapı başarıyla oluşturuldu:")
    print("  - yargitay_config.py")
    print("  - yargitay_pcloud.py")
    print("  - yargitay_database.py")
    print("  - yargitay_scraper.py")
    print("\nAna script (yargitay.py) bu modülleri kullanacak şekilde")
    print("güncellenebilir. Mevcut yargitay.py yedeğiniz (yedekscript.py) güvende.")
    print("=" * 50 + "\n")


if __name__ == "__main__":
    main()

