REGISTER /opt/hadoop/share/hadoop/tools/lib/hadoop-aws-*.jar;
REGISTER /opt/hadoop/share/hadoop/tools/lib/aws-java-sdk-*.jar;

dim_raw = LOAD 's3a://input-data/Plant_Produits_uncleaned.csv'
    USING PigStorage(',')
    AS (Product_Family:chararray, Product_Family_Id:int, Product_Group:chararray,
        Product_Group_id:int, Product_Name:chararray, Product_Name_id:int,
        Product_Size:chararray, Product_Type:chararray, Climate_Type:chararray,
        Soil_Quality:chararray, Internal_Code:chararray, Notes:chararray);

dim_trimmed = FOREACH dim_raw GENERATE
    Product_Family, Product_Family_Id, Product_Group, Product_Group_id,
    Product_Name, Product_Name_id, Product_Size, Product_Type;

dim_clean = FILTER dim_trimmed BY
    (Product_Family IS NOT NULL AND TRIM(Product_Family) != '') OR
    (Product_Group   IS NOT NULL AND TRIM(Product_Group)   != '') OR
    (Product_Name    IS NOT NULL AND TRIM(Product_Name)    != '') OR
    (Product_Size    IS NOT NULL AND TRIM(Product_Size)    != '');

dim_unique = DISTINCT dim_clean;

dim_final = FOREACH dim_unique GENERATE
    Product_Family,
    Product_Family_Id,
    Product_Group,
    Product_Group_id,
    Product_Name,
    Product_Name_id,
    Product_Size,
    Product_Type,
    CONCAT(Product_Size, CONCAT('-', Product_Type))          AS Category_Size,
    CONCAT(Product_Family, CONCAT('-', Product_Group))       AS Family_Group,
    (Product_Type == 'Indoor'  ? 'true' : 'false')           AS Is_Indoor,
    (Product_Type == 'Outdoor' ? 'true' : 'false')           AS Is_Outdoor;

STORE dim_final INTO 's3a://output-data/Plant_Produits_clean' USING PigStorage(',');