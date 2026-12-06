"""pytest yapılandırması: tests/report dizinini sys.path'e ekler (audit_common içe aktarımı için).

Bu testler çevrimdışıdır: yalnız repo dosyalarını okurlar (Docker/Flink/Kafka/ağ yok). Rapor ya da kanıtlar testleri
geçirmek için değiştirilmemelidir; başarısız bir test bir bulgudur (bkz. docs/audit/report_audit_requirements.md).
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)


def pytest_report_header(config):
    return "report audit: offline checks of docs/report/report.md against results/, rules/, models/, schemas/"
