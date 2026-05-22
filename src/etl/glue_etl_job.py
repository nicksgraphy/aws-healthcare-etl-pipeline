import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrameCollection
from awsgluedq.transforms import EvaluateDataQuality
from awsglue.dynamicframe import DynamicFrame
import re

# Script generated for node Custom Transform
def MyTransform(glueContext, dfc) -> DynamicFrameCollection:
    from pyspark.sql import functions as F
    from awsglue.dynamicframe import DynamicFrame, DynamicFrameCollection

    df = dfc.select(list(dfc.keys())[0]).toDF()

    df = df.withColumn("health_status",
        F.when(F.col("oxygen_level") < 90, "Critical")
         .when(F.col("temperature") > 100, "Fever")
         .when(F.col("heart_rate") > 100, "High Risk")
         .when(
             (F.col("heart_rate") > 90) |
             (F.col("oxygen_level") < 95) |
             (F.col("temperature") > 99),
             "Warning"
         )
         .otherwise("Normal")
    )

    df = df.withColumn("alert_flag",
        F.when(
            (F.col("oxygen_level") < 90) |
            (F.col("temperature") > 100) |
            (F.col("heart_rate") > 100),
            True
        ).otherwise(False)
    )

    dyf = DynamicFrame.fromDF(df, glueContext, "transformed")
    return DynamicFrameCollection({"transformed": dyf}, glueContext)
args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node Devices
Devices_node1779405796704 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://patient-health-monitoring-ns3/raw/devices/"], "recurse": True}, transformation_ctx="Devices_node1779405796704")

# Script generated for node Vitals
Vitals_node1779405576816 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://patient-health-monitoring-ns3/raw/vitals/"], "recurse": True}, transformation_ctx="Vitals_node1779405576816")

# Script generated for node Patients
Patients_node1779405771210 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://patient-health-monitoring-ns3/raw/patients/"], "recurse": True}, transformation_ctx="Patients_node1779405771210")

# Script generated for node Renamed keys for Join2
RenamedkeysforJoin2_node1779406276851 = ApplyMapping.apply(frame=Devices_node1779405796704, mappings=[("device_id", "string", "devices_device_id", "string"), ("patient_id", "string", "devices_patient_id", "string"), ("device_type", "string", "devices_device_type", "string"), ("status", "string", "devices_status", "string"), ("last_sync", "string", "devices_last_sync", "string")], transformation_ctx="RenamedkeysforJoin2_node1779406276851")

# Script generated for node Renamed keys for Join
RenamedkeysforJoin_node1779406009396 = ApplyMapping.apply(frame=Patients_node1779405771210, mappings=[("patient_id", "string", "patients_patient_id", "string"), ("name", "string", "patients_name", "string"), ("age", "string", "patients_age", "string"), ("gender", "string", "patients_gender", "string"), ("city", "string", "patients_city", "string"), ("disease", "string", "patients_disease", "string")], transformation_ctx="RenamedkeysforJoin_node1779406009396")

# Script generated for node Join1
Vitals_node1779405576816DF = Vitals_node1779405576816.toDF()
RenamedkeysforJoin_node1779406009396DF = RenamedkeysforJoin_node1779406009396.toDF()
Join1_node1779405879850 = DynamicFrame.fromDF(Vitals_node1779405576816DF.join(RenamedkeysforJoin_node1779406009396DF, (Vitals_node1779405576816DF['patient_id'] == RenamedkeysforJoin_node1779406009396DF['patients_patient_id']), "left"), glueContext, "Join1_node1779405879850")

# Script generated for node Join2
Join1_node1779405879850DF = Join1_node1779405879850.toDF()
RenamedkeysforJoin2_node1779406276851DF = RenamedkeysforJoin2_node1779406276851.toDF()
Join2_node1779406089740 = DynamicFrame.fromDF(Join1_node1779405879850DF.join(RenamedkeysforJoin2_node1779406276851DF, (Join1_node1779405879850DF['patient_id'] == RenamedkeysforJoin2_node1779406276851DF['devices_patient_id']), "left"), glueContext, "Join2_node1779406089740")

# Script generated for node Filter
Filter_node1779406414513 = Filter.apply(frame=Join2_node1779406089740, f=lambda row: (bool(re.match(".+", row["heart_rate"])) and bool(re.match(".+", row["oxygen_level"])) and bool(re.match(".+", row["temperature"]))), transformation_ctx="Filter_node1779406414513")

# Script generated for node Change Schema
ChangeSchema_node1779406761690 = ApplyMapping.apply(frame=Filter_node1779406414513, mappings=[("blood_pressure", "string", "blood_pressure", "string"), ("patients_name", "string", "name", "string"), ("patients_age", "string", "age", "string"), ("oxygen_level", "string", "oxygen_level", "double"), ("devices_status", "string", "status", "string"), ("devices_last_sync", "string", "last_sync", "string"), ("patient_id", "string", "patient_id", "string"), ("patients_disease", "string", "disease", "string"), ("timestamp", "string", "timestamp", "string"), ("patients_gender", "string", "gender", "string"), ("devices_device_id", "string", "device_id", "string"), ("devices_device_type", "string", "device_type", "string"), ("heart_rate", "string", "heart_rate", "double"), ("patients_city", "string", "city", "string"), ("temperature", "string", "temperature", "double")], transformation_ctx="ChangeSchema_node1779406761690")

# Script generated for node Custom Transform
CustomTransform_node1779407279720 = MyTransform(glueContext, DynamicFrameCollection({"ChangeSchema_node1779406761690": ChangeSchema_node1779406761690}, glueContext))

# Script generated for node Select From Collection
SelectFromCollection_node1779407642540 = SelectFromCollection.apply(dfc=CustomTransform_node1779407279720, key=list(CustomTransform_node1779407279720.keys())[0], transformation_ctx="SelectFromCollection_node1779407642540")

# Script generated for node processed-reports
EvaluateDataQuality().process_rows(frame=SelectFromCollection_node1779407642540, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1779404660412", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
processedreports_node1779407061117 = glueContext.getSink(path="s3://patient-health-monitoring-ns3/processed/reports/", connection_type="s3", updateBehavior="UPDATE_IN_DATABASE", partitionKeys=[], enableUpdateCatalog=True, transformation_ctx="processedreports_node1779407061117")
processedreports_node1779407061117.setCatalogInfo(catalogDatabase="healthcare_db",catalogTableName="patient_health_reports")
processedreports_node1779407061117.setFormat("glueparquet", compression="snappy")
processedreports_node1779407061117.writeFrame(SelectFromCollection_node1779407642540)
job.commit()