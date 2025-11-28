import java.text.SimpleDateFormat
import java.time.{LocalDate, LocalDateTime}
import com.databricks.spark.xml.functions.from_xml
import com.databricks.spark.xml.schema_of_xml
import com.google.cloud.bigquery.storage.v1.CreateWriteStreamRequest
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.kudu.spark.kudu._
import org.apache.spark.SparkContext
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{DataType, StructField, _}
import org.apache.spark.sql.{DataFrame, Row, SaveMode, SparkSession}

import java.time.format.DateTimeFormatter
import scala.sys.process._
import scala.util.Try
import scala.util.matching.Regex
import com.google.cloud.bigquery.{BigQueryException, BigQueryOptions, FieldValueList, QueryJobConfiguration}

import scala.collection.JavaConversions._
import scala.collection.mutable.ListBuffer
import org.apache.spark.sql.functions._
import com.google.auth.oauth2.GoogleCredentials
import com.google.cloud.bigquery.storage.v1._
import org.apache.spark.sql.expressions.Window
import com.google.api.gax.core.FixedCredentialsProvider
import com.google.api.core.ApiFuture
import org.json.JSONArray

object Utils {
  def printlog(msg: String) = {
    System.err.println(new SimpleDateFormat("yy/MM/dd hh:mm:ss").format(System.currentTimeMillis()) + " " + msg)
  }

  val log_level: String = "DEBUG"

  def load_metadata_csv(sparkContext: SparkContext, path_maestra: String, path_estructura: String): (Array[Array[String]], Array[Array[String]]) = {
    val metadata_maestra = sparkContext.textFile(path_maestra).map(x => x.split(";")).collect()
    val metadata_estructuras = sparkContext.textFile(path_estructura).map(x => x.split(";")).collect()
    return (metadata_maestra, metadata_estructuras)
  }

  def load_metadata_csv_hdfs(spark: SparkSession, path_maestra: String, path_estructura: String): (Array[Array[String]], Array[Array[String]]) = {
    import spark.implicits._
    val metadata_maestra = spark.sql("SELECT * FROM %s".format(path_maestra)).map { row => row.toSeq.toArray.map(r => r.toString) }.collect()
    val metadata_estructuras = spark.sql("SELECT * FROM %s".format(path_estructura)).map { row => row.toSeq.toArray.map(r => r.toString) }.collect()
    return (metadata_maestra, metadata_estructuras)
  }

  def load_metadata_kudu(spark: SparkSession, kudu_master: String, path_maestra: String, path_estructura: String): (Array[Array[String]], Array[Array[String]]) = {
    import spark.implicits._
    val metadata_maestra = spark.read.format("org.apache.kudu.spark.kudu").options(Map("kudu.master" -> kudu_master, "kudu.table" -> path_maestra)).kudu.map { row => row.toSeq.toArray.map(r => r.toString) }.collect()
    val metadata_estructuras = spark.read.format("org.apache.kudu.spark.kudu").options(Map("kudu.master" -> kudu_master, "kudu.table" -> path_estructura)).kudu.map { row => row.toSeq.toArray.map(r => r.toString) }.collect()
    return (metadata_maestra, metadata_estructuras)
  }

  def build_query(json_paths: Array[String], column_name: Array[String]): String = {
    var arg_jur = "SELECT index, kafka_time, " + json_paths(0).toString + " AS " + column_name(0)
    for (x <- 1 to json_paths.length - 1) {
      arg_jur = arg_jur + ", " + json_paths(x).toString + " AS " + column_name(x)
    }
    arg_jur = arg_jur + " FROM Data"
    return (arg_jur)
  }

  def build_query_filters(path_identificador: String): String = {
    var dato = path_identificador.split("&")
    var path_id = dato(0)
    var dato_id = dato(1)
    var arg = "SELECT * FROM DataIN WHERE " + path_id.toString + " = " + dato_id.toString
    for (x <- 1 to (dato.length - 1) / 2) {
      path_id = dato(x)
      dato_id = dato(x)
    }
    arg = arg + " FROM Data"
    return (arg)
  }

  def get_maestra(identificador: String, metadata_maestra: Array[Array[String]]): (Array[String], Array[String], Array[String], Array[String], Array[String], Array[String], Array[String]) = {
    var estructura_request = for (item <- metadata_maestra if item(1) == identificador) yield item(2)
    var estructura_response = for (item <- metadata_maestra if item(1) == identificador) yield item(3)
    var path_identificador = for (item <- metadata_maestra if item(1) == identificador) yield item(4)
    var base_datos = for (item <- metadata_maestra if item(1) == identificador) yield item(5)
    var tabla = for (item <- metadata_maestra if item(1) == identificador) yield item(6)
    var estado_parametrizacion = for (item <- metadata_maestra if item(1) == identificador) yield item(7) // Activo o Inactivo
    var flag_cambio = for (item <- metadata_maestra if item(1) == identificador) yield item(11)
    return (estructura_request, estructura_response, path_identificador, base_datos, tabla, estado_parametrizacion,flag_cambio)
  }

  def get_estructuras(estructura: String, metadata_estructuras: Array[Array[String]]): (Array[String], Array[String], Array[String]) = {
    val json_path = for (item <- metadata_estructuras if item(4) == estructura) yield item(1)
    val nombre_Columna = for (item <- metadata_estructuras if item(4) == estructura) yield item(2)
    val tipo_dato = for (item <- metadata_estructuras if item(4) == estructura) yield item(3)
    return (json_path, nombre_Columna, tipo_dato)
  }

  def load_metadata_gcp(clientRead: com.google.cloud.bigquery.BigQuery, dataSet: String, proyectoGcp: String, metadataMaestra: String, metadataEstructuras: String, identificador: String, spark: org.apache.spark.sql.SparkSession): (Array[String], Array[String], Array[String], Array[String], Array[String], Array[String], Array[String], org.apache.spark.sql.DataFrame) = {
    val queryConfigTableMaestra = QueryJobConfiguration
      .newBuilder("SELECT TO_JSON_STRING(t) FROM `%s.%s.%s` AS t order by id_parametrizacion asc"
        .format(proyectoGcp, dataSet, metadataMaestra))
      .setUseLegacySql(false)
      .build()
    val resultsTableMaestra = clientRead.query(queryConfigTableMaestra)
    val listaTablaMaestra = ListBuffer[String]()

    for (row: FieldValueList <- resultsTableMaestra.iterateAll()) {
      for (vae <- row) {
        listaTablaMaestra += vae.getValue.toString
      }
    }

    import spark.implicits._

    val listTableMaestra = listaTablaMaestra.toDS()
    var dfMaestra = spark.read.json(listTableMaestra)
    dfMaestra = dfMaestra.where(col("identificador") === identificador).select("estructura_request", "estructura_response", "path_clasificador", "base_datos", "tabla", "estado", "plataforma")

    val estructura_request: Array[String] = dfMaestra.select("estructura_request").map(f => f.getString(0)).collect()
    val estructura_response: Array[String] = dfMaestra.select("estructura_response").map(f => f.getString(0)).collect()
    val query_identificador: Array[String] = dfMaestra.select("path_clasificador").map(f => f.getString(0)).collect()
    val base_datos: Array[String] = dfMaestra.select("base_datos").map(f => f.getString(0)).collect()
    val tabla: Array[String] = dfMaestra.select("tabla").map(f => f.getString(0)).collect()
    val estado_parametrizacion: Array[String] = dfMaestra.select("estado").map(f => f.getString(0)).collect()
    val flag_cambio: Array[String] = dfMaestra.select("plataforma").map(f => f.getString(0)).collect()

    // Consultar y traer metadata estructuras GCP
    val queryConfigTableEstructuras = QueryJobConfiguration
      .newBuilder("SELECT TO_JSON_STRING(t) FROM `%s.%s.%s` AS t"
        .format(proyectoGcp, dataSet, metadataEstructuras))
      .setUseLegacySql(false)
      .build()
    val resultsTableEstructuras = clientRead.query(queryConfigTableEstructuras)
    val listaTablaEstructuras = ListBuffer[String]()

    for (row: FieldValueList <- resultsTableEstructuras.iterateAll()) {
      for (vae <- row) {
        listaTablaEstructuras += vae.getValue.toString
      }
    }

    val listTableEstructuras = listaTablaEstructuras.toDS()
    var dfEstructura = spark.read.json(listTableEstructuras)
    return (estructura_request, estructura_response, query_identificador, base_datos, tabla, estado_parametrizacion, flag_cambio, dfEstructura)
  }

  def get_filtrar_estructura(dfEstructura: org.apache.spark.sql.DataFrame, estructura: String, spark: org.apache.spark.sql.SparkSession): (Array[String], Array[String], Array[String]) = {
    import spark.implicits._
    var df_estructuras_gcp = dfEstructura.where(col("estructura") === estructura).select("paths", "nombre_columna", "tipo_dato")
    //Utils.printlog(" == Cantidad de filas del dataframe de estructuras " + df_estructuras_gcp.count().toString)

    val paths: Array[String] = df_estructuras_gcp.select("paths").map(f => f.getString(0)).collect()
    val column_name: Array[String] = df_estructuras_gcp.select("nombre_columna").map(f => f.getString(0)).collect()
    val column_type: Array[String] = df_estructuras_gcp.select("tipo_dato").map(f => f.getString(0)).collect()
    return (paths, column_name, column_type)
  }

  def BigqueryWrite(df: org.apache.spark.sql.DataFrame, projectId: String, datasetName: String, tableName: String, credentials: GoogleCredentials, client: BigQueryWriteClient, particiones_df: Int): Unit = {
    var dfBigQuery = df
    printlog("INFO: BQ: Iniciando proceso de escritura en bigquery")

    for (i <- dfBigQuery.schema.fields) {
      if (i.dataType == TimestampType) {
        dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name).cast(DoubleType))
        dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name) * 1000000)
        dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name).cast(LongType))
      }
    }
    Utils.printlog("INFO: BQ: DataFrame BigQuery creado correctamente.")

    val stream: WriteStream = WriteStream.newBuilder().setType(WriteStream.Type.COMMITTED).build()
    val parentTable: TableName = TableName.of(projectId, datasetName, tableName)
    val createWriteStreamRequest: CreateWriteStreamRequest =
      CreateWriteStreamRequest.newBuilder()
        .setParent(parentTable.toString)
        .setWriteStream(stream)
        .build()

    val writeStream: WriteStream = client.createWriteStream(createWriteStreamRequest)
    val writer: JsonStreamWriter = JsonStreamWriter
      .newBuilder(writeStream.getName, writeStream.getTableSchema)
      .setCredentialsProvider(FixedCredentialsProvider.create(credentials))
      .build()

    var rangeRecords = 5000
    var countDf = dfBigQuery.count()
    Utils.printlog(" INFO: Tamaño de DataFrame a escribir: %s".format(countDf))
    var numPartitions = (countDf / rangeRecords).toInt

    dfBigQuery = dfBigQuery.withColumn("repetidosXX", lit("None"))
    val window = Window.partitionBy(col("repetidosXX")).orderBy("repetidosXX")
    dfBigQuery = dfBigQuery.withColumn("Index", row_number().over(window))

    for (i <- 0 to numPartitions) {
      var newDf = dfBigQuery.where((col("Index") > i * rangeRecords) && (col("Index") <= (i + 1) * rangeRecords))
      if (newDf.count() > 0) {
        Utils.printlog(" INFO: Tamaño newDf: %s".format(newDf.count()))
        newDf = newDf.drop(col("Index"))
        newDf = newDf.drop(col("repetidosXX"))

        val dfList = newDf.toJSON.collectAsList().toString
        var jsonArr: JSONArray = new JSONArray(dfList)

        val future: ApiFuture[AppendRowsResponse] = writer.append(jsonArr)
        val response: AppendRowsResponse = future.get()
        Utils.printlog(" INFO: Filas agregadas correctamente a BigQuery: %s, %s".format(newDf.count(), response))
      }
    }

    val finalizeWriteStreamRequest: FinalizeWriteStreamRequest = FinalizeWriteStreamRequest
      .newBuilder()
      .setName(writeStream.getName)
      .build()
    client.finalizeWriteStream(finalizeWriteStreamRequest)

    writer.close()
  }

  def cast_df(df: org.apache.spark.sql.DataFrame, list_names: Array[String], list_types: Array[String]): org.apache.spark.sql.DataFrame = {
    if (list_names.length == list_types.length) {
      var df_cast: org.apache.spark.sql.DataFrame = df
      var tipo: DataType = StringType
      for (x <- 0 to (list_names.length - 1)) {
        if (list_types(x) == "Timestamp_2") {
          df_cast = df_cast.withColumn(list_names(x), date_format(to_timestamp(col(list_names(x)), "yyyy/MM/dd HH:mm:ss"), "yyyy-MM-dd HH:mm:ss"))
            .withColumn(list_names(x), col(list_names(x)).cast(TimestampType))
        }
        if (list_types(x) == "Timestamp") {
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(TimestampType))
          df_cast = df_cast.withColumn(list_names(x), from_utc_timestamp(col(list_names(x)), "America/Bogota")) //TODO change to time_zone?
        }
        if (list_types(x) == "String") {
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(StringType))
        }
        if (list_types(x) == "Int") {
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(IntegerType))
        }
        if (list_types(x) == "Double") {
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(DoubleType))
        }
        if (list_types(x) == "Bigint") {
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(LongType))
        }
        if (list_types(x) == "Boolean") {
          df_cast = df_cast.withColumn(list_names(x), col(list_names(x)).cast(BooleanType))
        }
      }
      return (df_cast)
    } else {
      //println("Error en casteo: La cantidad de columnas generadas no es igual a la cantidad de nombres parametrizados")
      return (df)
    }
  }

  def addColumnIndex(sparkContext: org.apache.spark.sql.SQLContext, df: org.apache.spark.sql.DataFrame): org.apache.spark.sql.DataFrame = {
    sparkContext.createDataFrame(df.rdd.zipWithIndex.map { case (row, index) => Row.fromSeq(row.toSeq :+ index) }, StructType(df.schema.fields :+ StructField("index", LongType, false)))
  }

  def kuduWrite(df: org.apache.spark.sql.DataFrame, kudu_master: String, kuduTable: String, log_level: String): Boolean = {
    try {
      if (log_level == "INFO" || log_level == "DEBUG") {
        printlog("INFO StreamingX: Writing data to kudu")
      }
      df.write.format("org.apache.kudu.spark.kudu").options(Map("kudu.master" -> kudu_master, "kudu.table" -> kuduTable)).mode("append").save()
      if (log_level == "INFO" || log_level == "DEBUG" || log_level == "OUTPUT") {
        printlog("INFO StreamingX: Successfully written: " + df.count() + " records")
      }
      return true
    } catch {
      case exception: Exception =>
        if (log_level == "INFO" || log_level == "DEBUG" || log_level == "OUTPUT") {
          printlog("ERROR StreamingX: Error writing: " + df.count() + " records to kudu.")
        }
        if (log_level == "DEBUG") {
          System.err.println(exception)
        }
        return false
    }
  }


  def paths_revise(spark: SparkSession, df: DataFrame, paths: Array[String], column_name: Array[String], column_type: Array[String]): (Array[String], Array[String], Array[String], Boolean) = {

    var new_paths = Array[String]()
    var new_names = Array[String]()
    var new_types = Array[String]()
    var valid_paths = true
    for (x <- 0 until paths.length - 1) {
      if (Try(df.selectExpr(paths(x))).isSuccess) {
        new_paths = new_paths :+ paths(x)
        new_names = new_names :+ column_name(x)
        new_types = new_types :+ column_type(x)
      }
    }

    (new_paths, new_names, new_types, valid_paths)
  }

  def dividir_columna(df: org.apache.spark.sql.DataFrame, capacidad: Int, list_name_div: List[String], col_name_div: String): org.apache.spark.sql.DataFrame = {
    var df_test = df.select(col("*"), substring(col(col_name_div), 1, capacidad - 1).as(list_name_div(0)))
    for (s <- 1 to (list_name_div.length - 1)) {
      df_test = df_test.select(col("*"), substring(col(col_name_div), capacidad * s, capacidad - 1).as(list_name_div(s)))
    }
    df_test = df_test.drop(col_name_div)
    return (df_test)
  }

  def get_xml(spark: SparkSession, sparkContext: org.apache.spark.sql.SQLContext, sc: SparkContext, df: org.apache.spark.sql.DataFrame): (org.apache.spark.sql.DataFrame, org.apache.spark.sql.DataFrame, org.apache.spark.sql.DataFrame) = {
    import spark.implicits._

    val df1 = df.withColumn("index", monotonicallyIncreasingId())
    var DF_JSON = df1.select("periodo", "nro_id_sesion", "fecha_hora_kudu", "id_aplicacion", "index", "fecha_hora_operacion")

    var df_request = df1.select("index", "requestservice")
    df_request = df_request.withColumn("requestservice", regexp_replace(df_request("requestservice"), "<[a-zA-Z0-9-]*:", "<"))
    df_request = df_request.withColumn("requestservice", regexp_replace(df_request("requestservice"), "</[a-zA-Z0-9-]*:", "</"))
    val requestSchema = schema_of_xml(df_request.select("requestservice").as[String])
    df_request = df_request.withColumn("parsedRequest", from_xml($"requestservice", requestSchema))
    df_request = df_request.select("index", "parsedRequest.*")

    var df_response = df1.select("index", "responseservice")
    df_response = df_response.withColumn("responseservice", regexp_replace(df_response("responseservice"), "<[a-zA-Z0-9-]*:", "<"))
    df_response = df_response.withColumn("responseservice", regexp_replace(df_response("responseservice"), "</[a-zA-Z0-9-]*:", "</"))
    val responseSchema = schema_of_xml(df_response.select("responseservice").as[String])
    df_response = df_response.withColumn("parsedResponse", from_xml($"responseservice", responseSchema))
    df_response = df_response.select("index", "parsedResponse.*")

    return (DF_JSON, df_request, df_response)
  }

  def build_query_name(json_paths: Array[String], column_name: Array[String]): String = {
    if (json_paths.length == 0) {
      var arg_jur = "SELECT index FROM Data"
      return (arg_jur)
    }
    else {
      var arg_jur = "SELECT index," + json_paths(0).toString + " AS " + column_name(0)
      for (x <- 1 to json_paths.length - 1) {
        arg_jur = arg_jur + "," + json_paths(x).toString + " AS " + column_name(x)
      }
      arg_jur = arg_jur + " FROM Data"
      return (arg_jur)
    }
  }

  def insertLogs(df: org.apache.spark.sql.DataFrame, df_json_logs: org.apache.spark.sql.DataFrame, estadoXML: Boolean, estadoJSON: Boolean, kudu_master: String, tabla_logs: String, path_JSON_logs: String, servicio: String, stringLog: String, log_level: String): Boolean = {
    val fs = FileSystem.get(new Configuration())

    var path_guardar:String =""
    for( w <- 0 to 3){

      val date_int_format1 = DateTimeFormatter.ofPattern("yyyy-MM-dd")
      var fecha_actual1 = LocalDate.now()
      var dia_caido1 = fecha_actual1.minusDays(w)
      var dia_caido_amd1 = date_int_format1.format(dia_caido1)

      var df_dia_json = df_json_logs.where(col("jsonPayload.dataObject.operation.operationDate").contains(dia_caido_amd1.toString))

      if (df_dia_json.count()>0){
        val date_int_format = DateTimeFormatter.ofPattern("yyyyMMdd")
        var fecha_actual = LocalDate.now()
        var dia_caido = fecha_actual.minusDays(w)
        var dia_caido_amd = date_int_format.format(dia_caido)

        path_guardar = path_JSON_logs + servicio + "_" + dia_caido_amd.toString
        var path_servicio_hdfs = new Path(path_guardar)
        var estado: Boolean = false


        if(fs.exists(path_servicio_hdfs)) {
          if (log_level == "INFO" || log_level == "DEBUG") {
            printlog("INFO StreamingX: Guardando archivo JSON logs segunda vez para el dia %s".format(dia_caido_amd))
          }
          df_dia_json.write.format("json").mode(SaveMode.Append).json(path_guardar)
          estado = true
        }
        else{
          if (log_level == "INFO" || log_level == "DEBUG") {
            printlog("INFO StreamingX: Guardando archivo JSON logs primera vez para el dia %s".format(dia_caido_amd))
          }
          path_guardar = path_JSON_logs + servicio + "_" + dia_caido_amd.toString
          df_dia_json.write.json(path_guardar)
          estado = true
        }
      }
    }
    /*
    var menosdias = 0
    val date_int_format = DateTimeFormatter.ofPattern("yyyyMMdd")
    var fecha_actual = LocalDate.now()
    var dia_caido = fecha_actual.minusDays(menosdias)
    var dia_caido_amd = date_int_format.format(dia_caido)

    var path_guardar = path_JSON_logs + servicio + "_" + dia_caido_amd.toString
    var path_servicio_hdfs = new Path(path_guardar)

    if(fs.exists(path_servicio_hdfs)) {
      if (log_level == "INFO" || log_level == "DEBUG") {
        printlog("INFO StreamingX: Guardando archivo JSON logs segunda vez")
      }
      df_json_logs.write.mode(SaveMode.Append).json(path_guardar)
    }
    else{
      if (log_level == "INFO" || log_level == "DEBUG") {
        printlog("INFO StreamingX: Guardando archivo JSON logs primera vez")
      }
      var path_guardar = path_JSON_logs + servicio + "_" + new SimpleDateFormat("yyyyMMdd").format(System.currentTimeMillis())
      df_json_logs.write.json(path_guardar)
    }
     */

    if (log_level == "DEBUG") {
      Utils.printlog("DEBUG StreamingX: Estado cargue: %s".format(stringLog))
    }
    //val path_final = path_JSON_logs + servicio + "_" + new SimpleDateFormat("yyyyMMdd_HHmmss").format(System.currentTimeMillis())
    var stringXML = "No"
    var stringJSON = "No"
    if (estadoXML) {
      stringXML = "Si"
    }
    if (estadoJSON) {
      stringJSON = "Si"
    }
    var df_logs = (
      df
        .withColumn("carga_xml", lit(stringXML))
        .withColumn("carga_json", lit(stringJSON))
        .withColumn("ruta", lit(path_guardar))
        .withColumn("estado", lit(stringLog))
        .withColumnRenamed("idService", "cod_servicio")
        .select("periodo", "fecha_hora_operacion", "nro_id_sesion", "fecha_hora_kudu", "cod_servicio", "id_aplicacion", "ruta", "carga_json", "carga_xml", "estado")
      )
    if (log_level == "DEBUG") {
      Utils.printlog("DEBUG StreamingX: Subiendo en tabla kudu de logs %s".format(tabla_logs))
    }
    var estado = kuduWrite(df_logs, kudu_master, tabla_logs, log_level)
    /*
    if (log_level == "INFO" || log_level == "DEBUG") {
      printlog("INFO StreamingX: Guardando archivo JSON logs")
    }
    df_json_logs.write.json(path_final)
     */
    return (estado)
  }

  def kinit(usuario_kerberos: String): Boolean = {
    val cmd = "kinit %s -kt %s.keytab".format(usuario_kerberos, usuario_kerberos)
    val output = cmd.!!
    printlog("Token kerberos actualizado")
    return true
  }

  def checkReloadMetadata(metadata_estructuras:Array[Array[String]], estructura_request:Array[String], estructura_response:Array[String], query_identificador:Array[String], base_datos:Array[String], tabla:Array[String], estado_parametrizacion:Array[String], reloadMetadata:Boolean, horas_recargar_metadata:List[Int], spark: SparkSession, kudu_master: String, path_maestra: String, path_estructura: String, identificador:String, usuario_kerberos: String): (Array[Array[String]], Array[String], Array[String], Array[String], Array[String], Array[String], Array[String], Boolean)={
    val newReloadMetadata = horas_recargar_metadata contains  LocalDateTime.now.getHour
    if (newReloadMetadata & !reloadMetadata){
      printlog("Actualizando metadata...")
      val (metadata_maestra, newMetadata_estructuras) = load_metadata_kudu(spark, kudu_master, path_maestra, path_estructura)
      val (newEstructura_request, newEstructura_response, newQuery_identificador, newBase_datos, newTabla, newEstado_parametrizacion,flag_cambio) = get_maestra(identificador, metadata_maestra)
      printlog("Metadata actualizada, Kinit: renovando ticket kerberos.")
      kinit(usuario_kerberos)
      return (newMetadata_estructuras, newEstructura_request, newEstructura_response, newQuery_identificador, newBase_datos, newTabla, newEstado_parametrizacion, newReloadMetadata)
    }
    else {
      printlog("NO se actualiza metadata")
      return (metadata_estructuras, estructura_request, estructura_response, query_identificador, base_datos, tabla, estado_parametrizacion, newReloadMetadata)
    }
  }
  def checkReloadMetadataGCP(dfEstructura: org.apache.spark.sql.DataFrame, estructura_request: Array[String], estructura_response: Array[String], query_identificador: Array[String], base_datos: Array[String], tabla: Array[String], estado_parametrizacion: Array[String], reloadMetadata: Boolean, horas_recargar_metadata: List[Int], spark: SparkSession, clientRead: com.google.cloud.bigquery.BigQuery, dataSet: String, proyectoGcp: String, metadataMaestra: String, metadataEstructuras: String, identificador: String, usuario_kerberos: String): (org.apache.spark.sql.DataFrame, Array[String], Array[String], Array[String], Array[String], Array[String], Array[String], Boolean) = {
    val newReloadMetadata = horas_recargar_metadata contains LocalDateTime.now.getHour
    if (newReloadMetadata & !reloadMetadata) {
      printlog("Actualizando metadata...")
      // Descomentar para leer desde kudu
      // val (metadata_maestra, newMetadata_estructuras) = load_metadata_kudu(spark, kudu_master, path_maestra, path_estructura)
      // val (newEstructura_request, newEstructura_response, newQuery_identificador, newBase_datos, newTabla, newEstado_parametrizacion, flag_cambio) = get_maestra(identificador, metadata_maestra)
      var (newEstructura_request, newEstructura_response, newQuery_identificador, newBase_datos, newTabla, newEstado_parametrizacion, newFlag_cambio, newDfEstructura) = Utils.load_metadata_gcp(clientRead, dataSet, proyectoGcp, metadataMaestra, metadataEstructuras, identificador, spark)
      printlog("Metadata actualizada, Kinit: renovando ticket kerberos.")
      kinit(usuario_kerberos)
      return (newDfEstructura, newEstructura_request, newEstructura_response, newQuery_identificador, newBase_datos, newTabla, newEstado_parametrizacion, newReloadMetadata)
    }
    else {
      printlog("NO se actualiza metadata")
      return (dfEstructura, estructura_request, estructura_response, query_identificador, base_datos, tabla, estado_parametrizacion, newReloadMetadata)
    }
  }
  def sparkToBq(): Unit = {

  }
}