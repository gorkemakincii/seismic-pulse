-- Etiket geri çekme (UC4: aday REVISED ile eşini kaybetti) için evaluation tablolarına label_status kolonu.
-- contract.hql'i bu değişiklikten ÖNCE kurulmuş bir metastore'da bir kez çalıştırılır (yeni kurulumda gerekmez):
--   scripts/hive.sh -f infra/hive/migrate_label_status.hql
-- Eski dosyalarda kolon yok: Avro şema çözümlemesi / Parquet ada göre okuma NULL verir (= DECIDED).
ALTER TABLE evaluation_avro ADD COLUMNS (label_status STRING);
ALTER TABLE evaluation_bounded ADD COLUMNS (label_status STRING);
