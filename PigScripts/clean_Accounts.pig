
-- Pig script pour nettoyer et enrichir Accounts_uncleaned.avro
REGISTER /opt/hadoop/share/hadoop/tools/lib/hadoop-aws-*.jar;
REGISTER /opt/hadoop/share/hadoop/tools/lib/aws-java-sdk-*.jar;
REGISTER /usr/local/pig-0.17.0/lib/piggybank.jar;

-- Chargement du fichier Avro depuis MinIO/S3
accounts_raw = LOAD 's3a://input-data/Accounts_uncleaned.avro'
    USING org.apache.pig.piggybank.storage.avro.AvroStorage();

-- Colonnes utiles (Pig va automatiquement détecter le schéma Avro)
accounts_trimmed = FOREACH accounts_raw GENERATE
    country_code,
    REPLACE(Account, ',', ' - ') AS Account,
    Master_id,
    Account_id,
    latitude2,
    longitude;
      

-- Suppression des lignes vides
accounts_clean = FILTER accounts_trimmed BY
    (country_code IS NOT NULL AND TRIM(country_code) != '') OR
    (Account      IS NOT NULL AND TRIM(Account)      != '');

-- Suppression des doublons
accounts_unique = DISTINCT accounts_clean;

-- Étape intermédiaire : calcul du Region
accounts_with_region = FOREACH accounts_unique GENERATE
    country_code,
    Account,
    Master_id,
    Account_id,
    latitude2,
    longitude,
    (
        (country_code IN ('AR','BR','CA','CO','CR','MX','US')) ?
            'Americas' :
        (country_code IN ('BE','BG','CH','CY','CZ','DE','ES','FI','FR','GB','GR',
                          'HR','HU','IE','IT','LU','NL','NO','PL','PT','SE')) ?
            'Europe' :
        (country_code IN ('CF','CI','EG','ET','GH','KE','MA','ZA')) ?
            'Africa' :
        (country_code IN ('QA','SA')) ?
            'MiddleEast' :
        (country_code IN ('AU','CN','JP','KR','MM','MY','NP','NZ','PH',
                          'PK','SG','TH','VN','KH')) ?
            'AsiaPacific' :
            'Other'
    ) AS Region;


-- Enrichissement final avec cast des IDs pour comparaison (sans Total_Sales)
accounts_final = FOREACH accounts_with_region GENERATE
    country_code,
    Account,
    Master_id,
    Account_id,
    latitude2,
    longitude,
    ((int)Account_id == (int)Master_id ? 'true' : 'false') AS Is_Master_Account,
    Region,
    ROUND(latitude2 * 100.0) / 100.0 AS Latitude_Rounded,
    ROUND(longitude * 100.0) / 100.0 AS Longitude_Rounded;

-- Stockage en CSV dans le bucket de sortie
STORE accounts_final INTO 's3a://output-data/Accounts_clean'
    USING PigStorage(',');
