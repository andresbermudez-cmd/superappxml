import com.google.cloud.bigquery.storage.v1.{AppendRowsResponse, BigQueryWriteClient, BigQueryWriteSettings, CreateWriteStreamRequest, FinalizeWriteStreamRequest, JsonStreamWriter, TableName, WriteStream}
import com.google.api.core.ApiFuture
import com.google.api.gax.core.FixedCredentialsProvider
import com.google.auth.oauth2.{GoogleCredentials, ServiceAccountCredentials}
import com.google.cloud.bigquery.{BigQueryException, BigQueryOptions, FieldValueList, QueryJobConfiguration}
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{StringType, _}
import org.apache.spark.streaming.kafka010.ConsumerStrategies.Assign
import org.apache.spark.streaming.kafka010.LocationStrategies.PreferConsistent
import org.apache.spark.streaming.kafka010._
import org.apache.spark.streaming.{Milliseconds, StreamingContext, Time}
import org.apache.spark.sql.expressions.Window
import org.json.JSONArray

import java.io.{File, FileInputStream}
import java.util.concurrent.ExecutionException
import scala.collection.mutable.ListBuffer
import com.google.cloud.storage._

import java.time.format.DateTimeFormatter
import java.time.{LocalDate, LocalDateTime}


object Framework_xml {
  def main(args: Array[String]): Unit = {
    if (args.length < 1) {
      System.err.println(
        """
				|Uso: streamingX <brokers> <topico>
				|  <topico> Topico Kafka a consumir
				|
			""".stripMargin)
      System.exit(1)
    }

    val topicSet: String = args(0)
    val partitionsTopics: Array[String] = args(1).split(",")

    // ======================================== Iniciando variables del config ========================================
    val (log_level,spark_master,path_maestra,path_estructura,kudu_master,ss_batch_secs,spark_log_level,brokers,group_id,security,sasl_mechanism,identificador,particiones_bq,project_id,base_de_datos,time_zone,name_bucket,usuario_kerberos,horas_recargar_metadata,campos_primarios_json,key) = StreamingInit.configInit()
    val (data_set_metadata, ruta_bucket) = StreamingInit.configInit1()

    Utils.kinit(usuario_kerberos) // Kinit Kerberos

    // ======================================== Abriendo archivo con credenciales de Google ========================================
    val credentialsPath = new File(f"$key%s.json")

    var credentials: GoogleCredentials = null
    val serviceAccountStream = new FileInputStream(credentialsPath)
    credentials = ServiceAccountCredentials.fromStream(serviceAccountStream)

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: Variables inicializadas")
    }
    if (log_level == "INFO" || log_level == "DEBUG") {
      Utils.printlog(" INFO StreamingX: Inicio del proceso, topico a consumir: " + topicSet + " Partition(s): " + args(1))
    }

    // ======================================== iniciar sesion y contexto de spark ========================================

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Iniciando session spark")
    }
    val spark = SparkSession.builder.enableHiveSupport().master(spark_master).getOrCreate()
    spark.sparkContext.setLogLevel(spark_log_level)
    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Spark iniciado correctamente")
    }

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Iniciando contexto de spark")
    }
    import spark.implicits._
    val sc = spark.sparkContext
    val sqlContext = new org.apache.spark.sql.SQLContext(sc)
    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Session y contexto de spark creado")
    }

    // ======================================== Variables entorno Google =====================================

    val creden: BigQueryWriteSettings = BigQueryWriteSettings.newBuilder().setCredentialsProvider(FixedCredentialsProvider.create(credentials)).build()
    val client: BigQueryWriteClient = BigQueryWriteClient.create(creden)

    val projectId: String = project_id
    val datasetName: String = base_de_datos

    // ======================================== Inicializando SparkStreaming ========================================
    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: Inicializando SparkStreaming")
    }
    val streamingContext = new StreamingContext(spark.sparkContext, Milliseconds(ss_batch_secs.toLong))
    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: SparkStreaming iniciado correctamente")
    }
    val kafkaParams = Map[String, Object](
      "bootstrap.servers" -> brokers,
      "security.protocol" -> security,
      "sasl.mechanism" -> sasl_mechanism,
      "sasl.kerberos.service.name" -> "kafka",
      "auto.offset.reset" -> "latest",
      "key.deserializer" -> classOf[StringDeserializer],
      "value.deserializer" -> classOf[StringDeserializer],
      "group.id" -> group_id,
      "enable.auto.commit" -> (false: java.lang.Boolean)
    )

    // ======================= Inicializando Kafka Streaming ==================================
    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: Inicializando Kafka Streaming")
    }
    val topicPartitionsList = ListBuffer[TopicPartition]()
    for (partition <- partitionsTopics) {
      topicPartitionsList += (new TopicPartition(topicSet, partition.toInt))
    }
    val topicPartitionsList1 = topicPartitionsList.toList
    val messages = KafkaUtils.createDirectStream[String, String](streamingContext, PreferConsistent, Assign[String, String](topicPartitionsList1, kafkaParams))

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG StreamingX: Kafka Streaming iniciado correctamente")
    }

    // ======================================== iniciar metadata ========================================

    if (log_level == "DEBUG") {
      Utils.printlog(" DEBUG: Empezando a leer metadata")
    }
//    var (metadata_maestra, metadata_estructuras) = Utils.load_metadata_kudu(spark, kudu_master, path_maestra, path_estructura)
//    var (estructura_request, estructura_response, query_identificador, base_datos, tabla, estado_parametrizacion, flag_cambio) = Utils.get_maestra(identificador, metadata_maestra)
    var reloadMetadata = true

    // Iniciando a leer metadata de GCP
    Utils.printlog(" Iniciando a leer metadata GCP")

    val dataSet: String = data_set_metadata
    val proyectoGcp: String = project_id
    val metadataMaestra: String = path_maestra
    val metadataEstructuras: String = path_estructura

    // Crear cliente de lectura para leer de GCP
    val credentialRead = key + ".json"
    val clientRead = BigQueryOptions.newBuilder()
      .setCredentials(ServiceAccountCredentials.fromStream(new FileInputStream(credentialRead)))
      .setProjectId(proyectoGcp).build().getService

    if (log_level == "DEBUG") {
      Utils.printlog(" BigQueryClient Iniciado correctamente ==> " + clientRead.toString)
      Utils.printlog(" DEBUG StreamingX: Metadata iniciada correctamente")
    }

    // Leer metadata Gcp
    var (estructura_request, estructura_response, query_identificador, base_datos, tabla, estado_parametrizacion, flag_cambio, dfEstructura) = Utils.load_metadata_gcp(clientRead, dataSet, proyectoGcp, metadataMaestra, metadataEstructuras, identificador, spark)

    // ======================= Inicializando el streaming de Jsons ==================================
    if (log_level == "DEBUG") {
      messages.map(record => record.value().toString).print()
    }
    if (log_level == " DEBUG") {
      Utils.printlog(" INFO StreamingX: Esperando primer batch, topico a consumir: " + topicSet + " Partition(s): " + args(1))
    }
    messages.foreachRDD { (rdd: RDD[ConsumerRecord[String, String]], t: Time) =>
      // ======================================== Reload metadata ========================================
//      val (newMetadata_estructuras, newEstructura_request, newEstructura_response, newQuery_identificador, newBase_datos, newTabla, newEstado_parametrizacion, newReloadMetadata) = Utils.checkReloadMetadata(metadata_estructuras, estructura_request, estructura_response, query_identificador, base_datos, tabla, estado_parametrizacion, reloadMetadata, horas_recargar_metadata, spark, kudu_master, path_maestra, path_estructura, identificador, usuario_kerberos)
//      metadata_estructuras = newMetadata_estructuras
//      estructura_request = newEstructura_request
//      estructura_response = newEstructura_response
//      query_identificador = newQuery_identificador
//      base_datos = newBase_datos
//      tabla = newTabla
//      estado_parametrizacion = newEstado_parametrizacion
//      reloadMetadata = newReloadMetadata

      // ======================================== Reload metadata GCP ========================================
      val (newDfEstructura, newEstructura_request, newEstructura_response, newQuery_identificador, newBase_datos, newTabla, newEstado_parametrizacion, newReloadMetadata) = Utils.checkReloadMetadataGCP(dfEstructura, estructura_request, estructura_response, query_identificador, base_datos, tabla, estado_parametrizacion, reloadMetadata, horas_recargar_metadata, spark, clientRead, dataSet, proyectoGcp, metadataMaestra, metadataEstructuras, identificador, usuario_kerberos)
      dfEstructura = newDfEstructura
      estructura_request = newEstructura_request
      estructura_response = newEstructura_response
      query_identificador = newQuery_identificador
      base_datos = newBase_datos
      tabla = newTabla
      estado_parametrizacion = newEstado_parametrizacion
      reloadMetadata = newReloadMetadata

      if (!rdd.isEmpty()) {
        var saved: Boolean = true
        val offsetRanges = rdd.asInstanceOf[HasOffsetRanges].offsetRanges
        try {

          // ======================= Inicializando la creacion del batch ==================================

          val json_record = rdd.map(record => (record.value()).toString) //.replace('\"', '\'')
          var df_json = spark.read.json(json_record)
          if (log_level == "DEBUG") {
            Utils.printlog(" DEBUG: Mensaje nuevo! Cantidad de tramas en StreamingBatch: %s".format(df_json.count()))
          }
          df_json.createOrReplaceTempView("DataIN")

          if (log_level == "DEBUG") {
            Utils.printlog(" DEBUG StreamingX: Creando DF inicial")
          }

          println("==== INICIO PROCESAMIENTO =====")
          for (y <- 0 to (query_identificador.length - 1)) {

            if (estado_parametrizacion(y).toLowerCase() == "activo") { // Verificar estado del filtro
              if (log_level == "DEBUG") {
                Utils.printlog(" DEBUG StreamingX: Aplicando filtro para %s.%s".format(base_datos(y), tabla(y)))
              }

              val query_prefiltro = query_identificador(y)
              val DF_Batch_Serv = spark.sql(query_prefiltro)

              if (DF_Batch_Serv.count() > 0) {
                if (log_level == "DEBUG") {
                  Utils.printlog(" DEBUG StreamingX: El servicio no es vacio, comienza procesamiento")
                }

                DF_Batch_Serv.createOrReplaceTempView("Data")
                val df_json_logs = DF_Batch_Serv

                var df = spark.sql(campos_primarios_json)
                // ======================================== Regex ======================================== //
                val df_logs_date = df.select("fecha_hora_operacion")
                df = df.withColumn("fecha_hora_operacion", regexp_replace(col("fecha_hora_operacion"), "-[0-9]+:[0-9]+", ""))
                df = df.withColumn("fecha_hora_operacion", regexp_replace(col("fecha_hora_operacion"), "T", " "))
                df = df.withColumn("periodo", regexp_replace(col("fecha_hora_operacion"), "\\.[0-9]+", ""))
                df = df.withColumn("periodo", regexp_replace(col("periodo"), " [0-9]+:[0-9]+:[0-9]+", ""))
                df = df.withColumn("periodo", regexp_replace(col("periodo"), "-", ""))
                df = df.withColumn("periodo", col("periodo").cast("int"))
                df = df.withColumn("fecha_hora_operacion", col("fecha_hora_operacion").cast(TimestampType))
                df = df.withColumn("fecha_hora_operacion", from_utc_timestamp($"fecha_hora_operacion", time_zone))
                df = df.withColumn("fecha_hora_kudu", current_timestamp())
                df = df.withColumn("fecha_hora_kudu", from_utc_timestamp($"fecha_hora_kudu", time_zone))
                df = df.withColumn("id_aplicacion", $"id_aplicacion".cast(StringType))

                val DF_Logs = df.select("idService", "periodo")
                val servicioo = DF_Logs.collect()(0)(0).toString
                val operationDate = df_logs_date.collect()(0).toString
                val operation_date = operationDate.replace("[", "")
                val operation_date2 = operation_date.replace("]", "")
                if (log_level == "DEBUG") {
                  Utils.printlog(" DEBUG StreamingX: El servicio a procesar es: %s".format(servicioo))
                }
                try {
                  //------ Extraccion XML
                  val (df_json_1, df_request, df_response) = Utils.get_xml(spark, spark.sqlContext, sc, df)
                  df = (
                    df
                      .withColumn("fecha_hora_operacion", from_utc_timestamp(col("fecha_hora_operacion"), time_zone))
                      .withColumn("periodo", date_format(col("fecha_hora_operacion"), "yyyyMMdd").cast("int"))
                    )

                  val Request: String = estructura_request(y).toString()
                  val Response: String = estructura_response(y).toString()

                  var plataforma_escritura: String = "bigquery"

                  if (Request != "" && Response == "") {
                    Utils.printlog("INFO: *** REQUEST NO ES VACÍO Y RESPONSE ES VACÍO ***")
//                    val (paths_request, column_name_request, column_type_request) = Utils.get_estructuras(estructura_request(y), metadata_estructuras)

                    // Filtrar metadata esctructuras request
                    val (paths_request, column_name_request, column_type_request) = Utils.get_filtrar_estructura(dfEstructura, estructura_request(y), spark)
                    val (new_paths_request, new_names_request, new_types_request, valid_paths_request) = Utils.paths_revise(spark, df_request, paths_request, column_name_request, column_type_request)
                    var stringLog = ""
                    var estado = false
                    if (valid_paths_request) {
                      val query_request = Utils.build_query_name(new_paths_request, new_names_request)
                      df_request.createOrReplaceTempView("Data")
                      var DF_XML_REQUEST = spark.sql(query_request)
                      DF_XML_REQUEST = Utils.cast_df(DF_XML_REQUEST, new_names_request, new_types_request)
                      val DF_XML = df_json_1.join(DF_XML_REQUEST, df_json_1("index") === DF_XML_REQUEST("index"), "leftouter").drop("index")
                      val kuduTable_up = "impala::%s.%s".format(base_datos(y), tabla(y))
                      if (log_level == "DEBUG") {
                        Utils.printlog(" DEBUG StreamingX: Subiendo en tabla kudu/BigQuery %s".format(kuduTable_up))
                      }

                      if (plataforma_escritura != "kudu" && plataforma_escritura != "bigquery" && plataforma_escritura != "kudu-bigquery") {
                        Utils.printlog(" INFO: El valor de la plataforma en la metadata maestra es inválido. " + plataforma_escritura)
                      }


//                      var dfBigQuery = DF_XML
//
//                      for (i <- dfBigQuery.schema.fields) {
//                        if (i.dataType == TimestampType) {
//                          dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name).cast(DoubleType))
//                          dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name) * 1000000)
//                          dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name).cast(LongType))
//                        }
//                      }
//                      Utils.printlog(" INFO: DataFrame BigQuery creado correctamente.")
//
//                      if (flag_cambio(y).toLowerCase() != "kudu" && flag_cambio(y).toLowerCase() != "bigquery" && flag_cambio(y).toLowerCase() != "kudu-bigquery") {
//                        Utils.printlog(" INFO: El valor de la plataforma en la metadata maestra es inválido. " + flag_cambio(y))
//                      }
//
//                      if (flag_cambio(y).toLowerCase() == "kudu") {
//                        Utils.printlog(" INFO: Escritura en Kudu")
//                        estado = Utils.kuduWrite(DF_XML, kudu_master, kuduTable_up, log_level)
//                        if (estado) {
//                          stringLog = "Cargue exitoso"
//                        } else {
//                          stringLog = "Error cargando a kudu"
//                        }
//                        messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
//                      }
//                      if (flag_cambio(y).toLowerCase() == "kudu-bigquery") {
//                        Utils.printlog(" INFO: Escritura en BigQuery y Kudu")
//
//                        estado = Utils.kuduWrite(DF_XML, kudu_master, kuduTable_up, log_level)
//                        if (estado) {
//                          stringLog = "Cargue exitoso"
//                        } else {
//                          stringLog = "Error cargando a kudu"
//                        }
//
//                        val tableName: String = tabla(y)
//
//                        try {
//                          val stream: WriteStream = WriteStream.newBuilder().setType(WriteStream.Type.COMMITTED).build()
//                          val parentTable: TableName = TableName.of(projectId, datasetName, tableName)
//                          val createWriteStreamRequest: CreateWriteStreamRequest =
//                            CreateWriteStreamRequest.newBuilder()
//                              .setParent(parentTable.toString)
//                              .setWriteStream(stream)
//                              .build()
//
//                          val writeStream: WriteStream = client.createWriteStream(createWriteStreamRequest)
//                          val writer: JsonStreamWriter = JsonStreamWriter
//                            .newBuilder(writeStream.getName, writeStream.getTableSchema)
//                            .setCredentialsProvider(FixedCredentialsProvider.create(credentials))
//                            .build()
//
//                          var rangeRecords = 5000
//                          var countDf = dfBigQuery.count()
//                          Utils.printlog(" INFO: Tamaño de DataFrame a escribir: %s".format(countDf))
//                          var numPartitions = (countDf / rangeRecords).toInt
//
//                          dfBigQuery = dfBigQuery.withColumn("repetidosXX", lit("None"))
//                          val window = Window.partitionBy(col("repetidosXX")).orderBy("repetidosXX")
//                          dfBigQuery = dfBigQuery.withColumn("Index", row_number().over(window))
//
//                          for (i <- 0 to numPartitions) {
//                            var newDf = dfBigQuery.where((col("Index") > i * rangeRecords) && (col("Index") <= (i + 1) * rangeRecords))
//                            if (newDf.count() > 0) {
//                              Utils.printlog(" INFO: Tamaño newDf: %s".format(newDf.count()))
//                              newDf = newDf.drop(col("Index"))
//                              newDf = newDf.drop(col("repetidosXX"))
//
//                              val dfList = newDf.toJSON.collectAsList().toString
//                              var jsonArr: JSONArray = new JSONArray(dfList)
//
//                              val future: ApiFuture[AppendRowsResponse] = writer.append(jsonArr)
//                              val response: AppendRowsResponse = future.get()
//                              Utils.printlog(" INFO: Filas agregadas correctamente a BigQuery: %s, %s".format(newDf.count(), response))
//                            }
//                          }
//
//                          val finalizeWriteStreamRequest: FinalizeWriteStreamRequest = FinalizeWriteStreamRequest
//                            .newBuilder()
//                            .setName(writeStream.getName)
//                            .build()
//                          client.finalizeWriteStream(finalizeWriteStreamRequest)
//
//                          writer.close()
//                          messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
//                        } catch {
//                          case e: ExecutionException => Utils.printlog(" INFO: Error al escribir las filas a BigQuery. \n" + e.toString)
//                        }
//
//                      }
//                      if (flag_cambio(y).toLowerCase() == "bigquery") {
//                        Utils.printlog(" INFO: Escritura en BigQuery")
//
//                        val tableName: String = tabla(y)
//
//                        try {
//                          val stream: WriteStream = WriteStream.newBuilder().setType(WriteStream.Type.COMMITTED).build()
//                          val parentTable: TableName = TableName.of(projectId, datasetName, tableName)
//                          val createWriteStreamRequest: CreateWriteStreamRequest =
//                            CreateWriteStreamRequest.newBuilder()
//                              .setParent(parentTable.toString)
//                              .setWriteStream(stream)
//                              .build()
//                          val writeStream: WriteStream = client.createWriteStream(createWriteStreamRequest)
//                          val writer: JsonStreamWriter = JsonStreamWriter
//                            .newBuilder(writeStream.getName, writeStream.getTableSchema)
//                            .setCredentialsProvider(FixedCredentialsProvider.create(credentials))
//                            .build()
//
//                          var rangeRecords = 5000
//                          var countDf = dfBigQuery.count()
//                          Utils.printlog(" INFO: Tamaño de DataFrame a escribir: %s".format(countDf))
//                          var numPartitions = (countDf / rangeRecords).toInt
//
//                          dfBigQuery = dfBigQuery.withColumn("repetidosXX", lit("None"))
//                          val window = Window.partitionBy(col("repetidosXX")).orderBy("repetidosXX")
//                          dfBigQuery = dfBigQuery.withColumn("Index", row_number().over(window))
//
//                          for (i <- 0 to numPartitions) {
//                            var newDf = dfBigQuery.where((col("Index") > i * rangeRecords) && (col("Index") <= (i + 1) * rangeRecords))
//                            if (newDf.count() > 0) {
//                              Utils.printlog(" INFO: Tamaño newDf: %s".format(newDf.count()))
//                              newDf = newDf.drop(col("Index"))
//                              newDf = newDf.drop(col("repetidosXX"))
//
//                              val dfList = newDf.toJSON.collectAsList().toString
//                              var jsonArr: JSONArray = new JSONArray(dfList)
//
//                              val future: ApiFuture[AppendRowsResponse] = writer.append(jsonArr)
//                              val response: AppendRowsResponse = future.get()
//                              Utils.printlog(" INFO: Filas agregadas correctamente a BigQuery: %s, %s".format(newDf.count(), response))
//                            }
//                          }
//
//                          val finalizeWriteStreamRequest: FinalizeWriteStreamRequest = FinalizeWriteStreamRequest
//                            .newBuilder()
//                            .setName(writeStream.getName)
//                            .build()
//                          client.finalizeWriteStream(finalizeWriteStreamRequest)
//
//                          writer.close()
                      if (plataforma_escritura == "bigquery") {
                        Utils.printlog(" INFO: Escritura en BigQuery")

                        val tableName: String = tabla(y)
                        val particiones_df: Int = (particiones_bq).toInt
                        try {
                          // Escritura a bigquery
                          Utils.BigqueryWrite(DF_XML, projectId, datasetName, tableName, credentials, client, particiones_df)
                          messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
                        } catch {
                          case e: ExecutionException => Utils.printlog(" INFO: Error al escribir las filas a BigQuery. \n" + e.toString)
                        }
                      }
                    }
                    else {
                      stringLog = "No se encontraron paths"
                    }
                    Utils.printlog(stringLog)
//                    Utils.insertLogs(df, df_json_logs, estado, true, kudu_master, tabla_logs, path_JSON_logs, servicioo, stringLog, log_level)

                  } else if (Request == "" && Response != "") {
                    Utils.printlog("INFO: *** REQUEST ES VACÍO Y RESPONSE NO ES VACÍO ***")
//                    val (paths_response, column_name_response, column_type_response) = Utils.get_estructuras(estructura_response(y), metadata_estructuras)
                  // Filtrar metadata estructuras response gcp
                    val (paths_response, column_name_response, column_type_response) = Utils.get_filtrar_estructura(dfEstructura, estructura_response(y), spark)
                    val (new_paths_response, new_names_response, new_types_response, valid_paths_response) = Utils.paths_revise(spark, df_response, paths_response, column_name_response, column_type_response)
                    var stringLog = ""
                    var estado = false
                    if (valid_paths_response) {
                      val query_response = Utils.build_query_name(new_paths_response, new_names_response)
                      df_response.createOrReplaceTempView("Data")
                      var DF_XML_RESPONSE = spark.sql(query_response)
                      DF_XML_RESPONSE = Utils.cast_df(DF_XML_RESPONSE, new_names_response, new_types_response)
                      val DF_XML = df_json_1.join(DF_XML_RESPONSE, df_json_1("index") === DF_XML_RESPONSE("index"), "leftouter").drop("index")
                      val kuduTable_up = "impala::%s.%s".format(base_datos(y), tabla(y))

                      if (plataforma_escritura != "kudu" && plataforma_escritura != "bigquery" && plataforma_escritura != "kudu-bigquery") {
                        Utils.printlog(" INFO: El valor de la plataforma en la metadata maestra es inválido. " + plataforma_escritura)
                      }

//                      var dfBigQuery = DF_XML
//
//                      for (i <- dfBigQuery.schema.fields) {
//                        if (i.dataType == TimestampType) {
//                          dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name).cast(DoubleType))
//                          dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name) * 1000000)
//                          dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name).cast(LongType))
//                        }
//                      }
//
//                      Utils.printlog(" INFO: DataFrame BigQuery creado correctamente.")
//
//                      if (log_level == "DEBUG") {
//                        Utils.printlog(" DEBUG StreamingX: Subiendo en tabla kudu/BigQuery %s".format(kuduTable_up))
//                      }
//
//                      if (flag_cambio(y).toLowerCase() != "kudu" && flag_cambio(y).toLowerCase() != "bigquery" && flag_cambio(y).toLowerCase() != "kudu-bigquery") {
//                        Utils.printlog(" INFO: El valor de la plataforma en la metadata maestra es inválido. " + flag_cambio(y))
//                      }
//
//                      if (flag_cambio(y).toLowerCase() == "kudu") {
//                        Utils.printlog(" INFO: Escritura en Kudu")
//                        estado = Utils.kuduWrite(DF_XML, kudu_master, kuduTable_up, log_level)
//                        if (estado) {
//                          stringLog = "Cargue exitoso"
//                        } else {
//                          stringLog = "Error cargando a kudu"
//                        }
//                      }
//                      if (flag_cambio(y).toLowerCase() == "kudu-bigquery") {
//                        Utils.printlog(" INFO: Escritura en BigQuery y Kudu")
//
//                        estado = Utils.kuduWrite(DF_XML, kudu_master, kuduTable_up, log_level)
//                        if (estado) {
//                          stringLog = "Cargue exitoso"
//                        } else {
//                          stringLog = "Error cargando a kudu"
//                        }
//
//                        val tableName: String = tabla(y)
//
//                        try {
//                          val stream: WriteStream = WriteStream.newBuilder().setType(WriteStream.Type.COMMITTED).build()
//                          val parentTable: TableName = TableName.of(projectId, datasetName, tableName)
//                          val createWriteStreamRequest: CreateWriteStreamRequest =
//                            CreateWriteStreamRequest.newBuilder()
//                              .setParent(parentTable.toString)
//                              .setWriteStream(stream)
//                              .build()
//                          val writeStream: WriteStream = client.createWriteStream(createWriteStreamRequest)
//
//                          val writer: JsonStreamWriter = JsonStreamWriter
//                            .newBuilder(writeStream.getName, writeStream.getTableSchema)
//                            .setCredentialsProvider(FixedCredentialsProvider.create(credentials))
//                            .build()
//
//                          var rangeRecords = 5000
//                          var countDf = dfBigQuery.count()
//                          Utils.printlog(" INFO: Tamaño de DataFrame a escribir: %s".format(countDf))
//                          var numPartitions = (countDf / rangeRecords).toInt
//
//                          dfBigQuery = dfBigQuery.withColumn("repetidosXX", lit("None"))
//                          val window = Window.partitionBy(col("repetidosXX")).orderBy("repetidosXX")
//                          dfBigQuery = dfBigQuery.withColumn("Index", row_number().over(window))
//
//                          for (i <- 0 to numPartitions) {
//                            var newDf = dfBigQuery.where((col("Index") > i * rangeRecords) && (col("Index") <= (i + 1) * rangeRecords))
//                            if (newDf.count() > 0) {
//                              Utils.printlog(" INFO: Tamaño newDf: %s".format(newDf.count()))
//                              newDf = newDf.drop(col("Index"))
//                              newDf = newDf.drop(col("repetidosXX"))
//
//                              val dfList = newDf.toJSON.collectAsList().toString
//                              var jsonArr: JSONArray = new JSONArray(dfList)
//
//                              val future: ApiFuture[AppendRowsResponse] = writer.append(jsonArr)
//                              val response: AppendRowsResponse = future.get()
//                              Utils.printlog(" INFO: Filas agregadas correctamente a BigQuery: %s, %s".format(newDf.count(), response))
//                            }
//                          }
//
//                          val finalizeWriteStreamRequest: FinalizeWriteStreamRequest = FinalizeWriteStreamRequest
//                            .newBuilder()
//                            .setName(writeStream.getName)
//                            .build()
//                          client.finalizeWriteStream(finalizeWriteStreamRequest)
//
//                          writer.close()
                      // Solo toma este if para la escritura a la plataforma bigquery segun los nuevos requerimientos de solo escritura a bigquery
                      if (plataforma_escritura == "bigquery") {
                        Utils.printlog(" INFO: Escritura en BigQuery")

                        val tableName: String = tabla(y)
                        val particiones_df: Int = (particiones_bq).toInt
                        try {
                          // Escritura a bigquery
                          Utils.BigqueryWrite(DF_XML, projectId, datasetName, tableName, credentials, client, particiones_df)
                          messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
                        }
                        catch {
                          case e: ExecutionException => Utils.printlog(" INFO: Error al escribir las filas a BigQuery. \n" + e.toString)
                        }
                      }
//
//                      if (flag_cambio(y).toLowerCase() == "bigquery") {
//                        Utils.printlog(" INFO: Escritura en BigQuery")
//
//                        val tableName: String = tabla(y)
//
//                        try {
//                          val stream: WriteStream = WriteStream.newBuilder().setType(WriteStream.Type.COMMITTED).build()
//                          val parentTable: TableName = TableName.of(projectId, datasetName, tableName)
//                          val createWriteStreamRequest: CreateWriteStreamRequest =
//                            CreateWriteStreamRequest.newBuilder()
//                              .setParent(parentTable.toString)
//                              .setWriteStream(stream)
//                              .build()
//                          val writeStream: WriteStream = client.createWriteStream(createWriteStreamRequest)
//
//                          val writer: JsonStreamWriter = JsonStreamWriter
//                            .newBuilder(writeStream.getName, writeStream.getTableSchema)
//                            .setCredentialsProvider(FixedCredentialsProvider.create(credentials))
//                            .build()
//
//                          var rangeRecords = 5000
//                          var countDf = dfBigQuery.count()
//                          Utils.printlog(" INFO: Tamaño de DataFrame a escribir: %s".format(countDf))
//                          var numPartitions = (countDf / rangeRecords).toInt
//
//                          dfBigQuery = dfBigQuery.withColumn("repetidosXX", lit("None"))
//                          val window = Window.partitionBy(col("repetidosXX")).orderBy("repetidosXX")
//                          dfBigQuery = dfBigQuery.withColumn("Index", row_number().over(window))
//
//                          for (i <- 0 to numPartitions) {
//                            var newDf = dfBigQuery.where((col("Index") > i * rangeRecords) && (col("Index") <= (i + 1) * rangeRecords))
//                            if (newDf.count() > 0) {
//                              Utils.printlog(" INFO: Tamaño newDf: %s".format(newDf.count()))
//                              newDf = newDf.drop(col("Index"))
//                              newDf = newDf.drop(col("repetidosXX"))
//
//                              val dfList = newDf.toJSON.collectAsList().toString
//                              var jsonArr: JSONArray = new JSONArray(dfList)
//
//                              val future: ApiFuture[AppendRowsResponse] = writer.append(jsonArr)
//                              val response: AppendRowsResponse = future.get()
//                              Utils.printlog(" INFO: Filas agregadas correctamente a BigQuery: %s, %s".format(newDf.count(), response))
//                            }
//                          }
//
//                          val finalizeWriteStreamRequest: FinalizeWriteStreamRequest = FinalizeWriteStreamRequest
//                            .newBuilder()
//                            .setName(writeStream.getName)
//                            .build()
//                          client.finalizeWriteStream(finalizeWriteStreamRequest)
//
//                          writer.close()
//                          messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
//                        } catch {
//                          case e: ExecutionException => Utils.printlog(" INFO: Error al escribir las filas a BigQuery. \n" + e.toString)
//                        }
//                      }
                    } else {
                      stringLog = "No se encontraron paths"
                    }
                    Utils.printlog(stringLog)
//                    Utils.insertLogs(df, df_json_logs, estado, true, kudu_master, tabla_logs, path_JSON_logs, servicioo, stringLog, log_level)
                  }
                  else if (Request != "" && Response != "") {
                    Utils.printlog("INFO: *** REQUEST Y RESPONSE NO SON VACÍOS ***")
//                    val (paths_request, column_name_request, column_type_request) = Utils.get_estructuras(estructura_request(y), metadata_estructuras)
//                    val (new_paths_request, new_names_request, new_types_request, valid_paths_request) = Utils.paths_revise(spark, df_request, paths_request, column_name_request, column_type_request)
//                    val (paths_response, column_name_response, column_type_response) = Utils.get_estructuras(estructura_response(y), metadata_estructuras)
//                    val (new_paths_response, new_names_response, new_types_response, valid_paths_response) = Utils.paths_revise(spark, df_response, paths_response, column_name_response, column_type_response)
                    // Filtrar metadata esctructuras request gcp
                    val (paths_request, column_name_request, column_type_request) = Utils.get_filtrar_estructura(dfEstructura, estructura_request(y), spark)
                    // Filtrar metadata estructuras response gcp
                    val (paths_response, column_name_response, column_type_response) = Utils.get_filtrar_estructura(dfEstructura, estructura_response(y), spark)

                    val (new_paths_request, new_names_request, new_types_request, valid_paths_request) = Utils.paths_revise(spark, df_request, paths_request, column_name_request, column_type_request)
                    val (new_paths_response, new_names_response, new_types_response, valid_paths_response) = Utils.paths_revise(spark, df_response, paths_response, column_name_response, column_type_response)

                    var estado = false
                    var stringLog = ""
                    if (valid_paths_request | valid_paths_response) {
                      val query_request = Utils.build_query_name(new_paths_request, new_names_request)
                      df_request.createOrReplaceTempView("Data")
                      var DF_XML_REQUEST = spark.sql(query_request)
                      DF_XML_REQUEST = Utils.cast_df(DF_XML_REQUEST, new_names_request, new_types_request)
                      val query_response = Utils.build_query_name(new_paths_response, new_names_response)
                      df_response.createOrReplaceTempView("Data")
                      var DF_XML_RESPONSE = spark.sql(query_response)
                      DF_XML_RESPONSE = Utils.cast_df(DF_XML_RESPONSE, new_names_response, new_types_response)

                      val DF_XML_REQUEST_RESPONSE = DF_XML_REQUEST.join(DF_XML_RESPONSE, Seq("index"), "leftouter")
                      val DF_XML = df_json_1.join(DF_XML_REQUEST_RESPONSE, Seq("index"), "leftouter").drop("index")
                      val kuduTable_up = "impala::%s.%s".format(base_datos(y), tabla(y))

//                      var dfBigQuery = DF_XML
//
//                      for (i <- dfBigQuery.schema.fields) {
//                        if (i.dataType == TimestampType) {
//                          dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name).cast(DoubleType))
//                          dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name) * 1000000)
//                          dfBigQuery = dfBigQuery.withColumn(i.name, col(i.name).cast(LongType))
//                        }
//                      }
//
//                      Utils.printlog(" INFO: DataFrame BigQuery creado correctamente.")
//
//                      if (log_level == "DEBUG") {
//                        Utils.printlog(" DEBUG StreamingX: Subiendo en tabla kudu/BigQuery %s".format(kuduTable_up))
//                      }
//
//                      if (flag_cambio(y).toLowerCase() != "kudu" && flag_cambio(y).toLowerCase() != "bigquery" && flag_cambio(y).toLowerCase() != "kudu-bigquery") {
//                        Utils.printlog(" INFO: El valor de la plataforma en la metadata maestra es inválido. " + flag_cambio(y))
//                      }
//
//                      if (flag_cambio(y).toLowerCase() == "kudu") {
//                        Utils.printlog(" INFO: Escritura en Kudu")
//                        estado = Utils.kuduWrite(DF_XML, kudu_master, kuduTable_up, log_level)
//                        if (estado) {
//                          stringLog = "Cargue exitoso"
//                        } else {
//                          stringLog = "Error cargando a kudu"
//                        }
//                      }
//
//                      if (flag_cambio(y).toLowerCase() == "kudu-bigquery") {
//                        Utils.printlog(" INFO: Escritura en BigQuery y Kudu")
//
//                        estado = Utils.kuduWrite(DF_XML, kudu_master, kuduTable_up, log_level)
//                        if (estado) {
//                          stringLog = "Cargue exitoso"
//                        } else {
//                          stringLog = "Error cargando a kudu"
//                        }
//
//                        val tableName: String = tabla(y)
//
//                        try {
//                          val stream: WriteStream = WriteStream.newBuilder().setType(WriteStream.Type.COMMITTED).build()
//                          val parentTable: TableName = TableName.of(projectId, datasetName, tableName)
//                          val createWriteStreamRequest: CreateWriteStreamRequest =
//                            CreateWriteStreamRequest.newBuilder()
//                              .setParent(parentTable.toString)
//                              .setWriteStream(stream)
//                              .build()
//                          val writeStream: WriteStream = client.createWriteStream(createWriteStreamRequest)
//
//                          val writer: JsonStreamWriter = JsonStreamWriter
//                            .newBuilder(writeStream.getName, writeStream.getTableSchema)
//                            .setCredentialsProvider(FixedCredentialsProvider.create(credentials))
//                            .build()
//
//                          var rangeRecords = 5000
//                          var countDf = dfBigQuery.count()
//                          Utils.printlog(" INFO: Tamaño de DataFrame a escribir: %s".format(countDf))
//                          var numPartitions = (countDf / rangeRecords).toInt
//
//                          dfBigQuery = dfBigQuery.withColumn("repetidosXX", lit("None"))
//                          val window = Window.partitionBy(col("repetidosXX")).orderBy("repetidosXX")
//                          dfBigQuery = dfBigQuery.withColumn("Index", row_number().over(window))
//
//                          for (i <- 0 to numPartitions) {
//                            var newDf = dfBigQuery.where((col("Index") > i * rangeRecords) && (col("Index") <= (i + 1) * rangeRecords))
//                            if (newDf.count() > 0) {
//                              Utils.printlog(" INFO: Tamaño newDf: %s".format(newDf.count()))
//                              newDf = newDf.drop(col("Index"))
//                              newDf = newDf.drop(col("repetidosXX"))
//
//                              val dfList = newDf.toJSON.collectAsList().toString
//                              var jsonArr: JSONArray = new JSONArray(dfList)
//
//                              val future: ApiFuture[AppendRowsResponse] = writer.append(jsonArr)
//                              val response: AppendRowsResponse = future.get()
//                              Utils.printlog(" INFO: Filas agregadas correctamente a BigQuery: %s, %s".format(newDf.count(), response))
//                            }
//                          }
//
//                          val finalizeWriteStreamRequest: FinalizeWriteStreamRequest = FinalizeWriteStreamRequest
//                            .newBuilder()
//                            .setName(writeStream.getName)
//                            .build()
//                          client.finalizeWriteStream(finalizeWriteStreamRequest)
//
//                          writer.close()
                      if (plataforma_escritura == "bigquery") {
                        Utils.printlog(" INFO: Escritura en BigQuery")

                        val tableName: String = tabla(y)
                        val particiones_df: Int = (particiones_bq).toInt
                        try {
                          // Escritura a bigquery
                          Utils.BigqueryWrite(DF_XML, projectId, datasetName, tableName, credentials, client, particiones_df)
                          messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
                        } catch {
                          case e: ExecutionException => Utils.printlog(" INFO: Error al escribir las filas a BigQuery. \n" + e.toString)
                        }
                      }
//                      if (flag_cambio(y).toLowerCase() == "bigquery") {
//                        Utils.printlog(" INFO: Escritura en BigQuery")
//
//                        val tableName: String = tabla(y)
//
//                        try {
//                          val stream: WriteStream = WriteStream.newBuilder().setType(WriteStream.Type.COMMITTED).build()
//                          val parentTable: TableName = TableName.of(projectId, datasetName, tableName)
//                          val createWriteStreamRequest: CreateWriteStreamRequest =
//                            CreateWriteStreamRequest.newBuilder()
//                              .setParent(parentTable.toString)
//                              .setWriteStream(stream)
//                              .build()
//                          val writeStream: WriteStream = client.createWriteStream(createWriteStreamRequest)
//                          val writer: JsonStreamWriter = JsonStreamWriter
//                            .newBuilder(writeStream.getName, writeStream.getTableSchema)
//                            .setCredentialsProvider(FixedCredentialsProvider.create(credentials))
//                            .build()
//
//                          var rangeRecords = 5000
//                          var countDf = dfBigQuery.count()
//                          Utils.printlog(" INFO: Tamaño de DataFrame a escribir: %s".format(countDf))
//                          var numPartitions = (countDf / rangeRecords).toInt
//
//                          dfBigQuery = dfBigQuery.withColumn("repetidosXX", lit("None"))
//                          val window = Window.partitionBy(col("repetidosXX")).orderBy("repetidosXX")
//                          dfBigQuery = dfBigQuery.withColumn("Index", row_number().over(window))
//
//                          for (i <- 0 to numPartitions) {
//                            var newDf = dfBigQuery.where((col("Index") > i * rangeRecords) && (col("Index") <= (i + 1) * rangeRecords))
//                            if (newDf.count() > 0) {
//                              Utils.printlog(" INFO: Tamaño newDf: %s".format(newDf.count()))
//                              newDf = newDf.drop(col("Index"))
//                              newDf = newDf.drop(col("repetidosXX"))
//
//                              val dfList = newDf.toJSON.collectAsList().toString
//                              var jsonArr: JSONArray = new JSONArray(dfList)
//
//                              val future: ApiFuture[AppendRowsResponse] = writer.append(jsonArr)
//                              val response: AppendRowsResponse = future.get()
//                              Utils.printlog(" INFO: Filas agregadas correctamente a BigQuery: %s, %s".format(newDf.count(), response))
//                            }
//                          }
//
//                          val finalizeWriteStreamRequest: FinalizeWriteStreamRequest = FinalizeWriteStreamRequest
//                            .newBuilder()
//                            .setName(writeStream.getName)
//                            .build()
//                          client.finalizeWriteStream(finalizeWriteStreamRequest)
//
//                          writer.close()
//                          messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
//                        } catch {
//                          case e: ExecutionException => Utils.printlog(" INFO: Error al escribir las filas a BigQuery. \n" + e.toString)
//                        }
//                      }
                    } else {
                      stringLog = "No se encontraron paths"
                    }
                    Utils.printlog(stringLog)
//                    Utils.insertLogs(df, df_json_logs, estado, true, kudu_master, tabla_logs, path_JSON_logs, servicioo, stringLog, log_level)
                  } else {
//                    Utils.insertLogs(df, df_json_logs, false, false, kudu_master, tabla_logs, path_JSON_logs, servicioo, "ERROR de parametrizacion", log_level)
                    if (log_level == "DEBUG") {
                      Utils.printlog(" DEBUG: ERROR en la parametrizacion no hay estructura para ese servicio")
                    }
                  }
                }
                catch {
                  case exception: Exception =>
                    Utils.printlog(" ERROR StreamingX: Error processing service %s.".format(servicioo))
                    System.err.println(exception.toString)

                    //TODO escbir en el storage los logs que no se carguen por error processing service
                    Utils.printlog(" INFO: Iniciando conexión al storage para guardar los logs no cargados.")

                    val credentialStorage = new File(f"$key%s.json")
                    val serviceAccountStreamStorage = new FileInputStream(credentialStorage)
                    val credentials = ServiceAccountCredentials.fromStream(serviceAccountStreamStorage)
                    val storage = StorageOptions.newBuilder.setCredentials(credentials).setProjectId(projectId).build.getService()

                    Utils.printlog(" Conexión al storage generada correctamente " + storage.toString)

                    var logsCargar: String = ""
                    val count = json_record.count()
                    var limite = 0

                    for (x <- json_record.collect()) {
                      //Utils.printlog("Log a guardar " + x)
                      if (x.contains(servicioo) && x.contains(operation_date2)) {
                        logsCargar = logsCargar + x
                      }
                      limite = limite + 1
                      if (limite == count) {
                        val now = LocalDateTime.now
                        val time_xml = DateTimeFormatter.ofPattern("yyyyMMdd_HHmmssSSS").format(now)
                        val carpeta = DateTimeFormatter.ofPattern("yyyyMMdd").format(now)
                        val objectName = ruta_bucket + carpeta + "/" + time_xml + ".json"
                        //val bucketName: String = "mbaas-logs-reprocesos"
                        val bucketName: String = name_bucket // nombre del bucket que se agrega desde el config
                        val blobId = BlobId.of(bucketName, objectName)
                        val blobInfo = BlobInfo.newBuilder(blobId).setContentType("text/plain").build()
                        import java.nio.charset.StandardCharsets
                        val blob = storage.create(blobInfo, logsCargar.getBytes(StandardCharsets.UTF_8))

                        Utils.printlog(" INFO: Logs agegrados correctamente en el Storage." + blob.toString())
                      }
                    }

                }
              }
            }
            else {
              if (log_level == "DEBUG") {
                Utils.printlog(" DEBUG StreamingX: El estado es: %s para el filtro %s.%s ".format(estado_parametrizacion(y), base_datos(y), tabla(y)))
              }
            }
          }

          if (log_level == "DEBUG") {
            Utils.printlog(" INFO StreamingX: ==== FIN PROCESAMIENTO BATCH=====")
            Utils.printlog(" INFO StreamingX: Esperando siguiente batch, topico a consumir: " + topicSet + " Partition(s): " + args(1))
          }
        }
        catch {
          case exception: Exception =>
            if (log_level == "INFO" || log_level == "DEBUG") {
              Utils.printlog(" ERROR StreamingX: Error processing stream.")
            }
            if (log_level == "DEBUG") {
              System.err.println(exception)
            }
        }
        //finally {
        //messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
        //}
      }
    }
    streamingContext.start()
    streamingContext.awaitTermination()
  }
}
//
//                }
//              }
//            }
//            else {
//              if (log_level == "DEBUG") {
//                Utils.printlog(" DEBUG StreamingX: El estado es: %s para el filtro %s.%s ".format(estado_parametrizacion(y), base_datos(y), tabla(y)))
//              }
//            }
//          }
//
//          if (log_level == "DEBUG") {
//            Utils.printlog(" INFO StreamingX: ==== FIN PROCESAMIENTO BATCH=====")
//            Utils.printlog(" INFO StreamingX: Esperando siguiente batch, topico a consumir: " + topicSet + " Partition(s): " + args(1))
//          }
//        }
//        catch {
//          case exception: Exception =>
//            if (log_level == "INFO" || log_level == "DEBUG") {
//              Utils.printlog(" ERROR StreamingX: Error processing stream.")
//            }
//            if (log_level == "DEBUG") {
//              System.err.println(exception)
//            }
//        }
//        //finally {
//        //messages.asInstanceOf[CanCommitOffsets].commitAsync(offsetRanges)
//        //}
//      }
//    }
//
//    streamingContext.start()
//    streamingContext.awaitTermination()
//  }
//}