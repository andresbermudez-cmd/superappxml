### **Diagrama de Flujo y Conexiones de la Arquitectura**

A continuación se presenta una visualización del flujo de datos a través del sistema, seguida de una descripción detallada de cada una de las conexiones entre los componentes.

#### **1. Diagrama de Flujo del Proceso**

Este diagrama ilustra el viaje de una transacción desde su origen en la "SuperApp" hasta que está disponible para el análisis de negocio.

```mermaid
graph TD
    subgraph "Fuente de Datos (SuperApp)"
        A[Microservicios de la SuperApp] -->|1. Genera Transacción| B(Apache Kafka);
    end

    subgraph "Pipeline de Procesamiento (Spark Streaming)"
        B -->|2. Consume Lote de Mensajes| C{Framework_xml.scala};

        subgraph "Lógica de Transformación"
            D[/"Google BigQuery<br>(Tabla de Metadatos)"/] -->|3. Carga Reglas de Negocio| C;
            C -->|4. Clasifica y Parsea XML| E[Transformación en Spark];
            E -->|5. Valida y Enriquece Datos| F[DataFrame Procesado];
        end
    end

    subgraph "Destino y Almacenamiento"
        F -->|6a. Escritura Exitosa| G["Google BigQuery<br>(Tabla de Datos)"];
        F -->|6b. Error de Procesamiento| H["Google Cloud Storage<br>(Bucket de Errores)"];
    end

    subgraph "Consumidores de Datos"
        G -->|7. Análisis y Reportes| I(Herramientas de BI / Analistas);
    end

    style A fill:#f9f,stroke:#333,stroke-width:2px
    style B fill:#f9f,stroke:#333,stroke-width:2px
    style G fill:#f9f,stroke:#333,stroke-width:2px
    style I fill:#f9f,stroke:#333,stroke-width:2px
```

#### **2. Identificación y Descripción de Conexiones**

Cada flecha en el diagrama representa una conexión crítica en la arquitectura:

**1. Conexión: Microservicios de la SuperApp → Apache Kafka**
*   **Origen**: Backend de los microservicios individuales (p. ej., servicio de pagos, servicio de usuarios).
*   **Destino**: Tópicos específicos en el clúster de Apache Kafka.
*   **Protocolo**: Protocolo binario de Kafka sobre TCP/IP.
*   **Propósito de Negocio**: **Ingesta de Eventos**. Capturar cada transacción de negocio como un evento inmutable. Sirve como el punto de entrada de datos al ecosistema analítico y desacopla los servicios operacionales del procesamiento de datos.

**2. Conexión: Pipeline Spark → Apache Kafka**
*   **Origen**: La aplicación Spark Streaming (`Framework_xml.scala`).
*   **Destino**: Los mismos tópicos en el clúster de Apache Kafka.
*   **Protocolo**: Protocolo binario de Kafka sobre TCP/IP, asegurado con **Kerberos (SASL)**.
*   **Propósito de Negocio**: **Consumo de Datos**. Es el inicio del proceso ETL. El pipeline se suscribe a los tópicos para recibir el flujo de transacciones en tiempo real de manera segura y autenticada.

**3. Conexión: Pipeline Spark → Google BigQuery (para Metadatos)**
*   **Origen**: La aplicación Spark Streaming, específicamente la clase `Utils.scala`.
*   **Destino**: Las tablas de metadatos (`path_maestra` y `path_estructura`) en un dataset de Google BigQuery.
*   **Protocolo**: gRPC (a través de la API de consulta de BigQuery).
*   **Propósito de Negocio**: **Dirección y Configuración Dinámica**. Permite que la lógica de negocio (cómo procesar los datos) sea flexible y configurable sin necesidad de redesplegar el código. Es el cerebro de la arquitectura dirigida por metadatos.

**4. Conexión: Pipeline Spark → Google BigQuery (para Datos)**
*   **Origen**: La aplicación Spark Streaming, tras transformar los datos.
*   **Destino**: Las tablas de datos de negocio en Google BigQuery.
*   **Protocolo**: gRPC (a través de la API de escritura en streaming de BigQuery, `BigQueryWriteClient`).
*   **Propósito de Negocio**: **Carga y Almacenamiento Analítico**. Es la entrega final de valor del pipeline. Los datos limpios, estructurados y enriquecidos se cargan en el data warehouse para hacerlos accesibles para el análisis.

**5. Conexión: Pipeline Spark → Google Cloud Storage**
*   **Origen**: El bloque de manejo de excepciones (`catch`) en `Framework_xml.scala`.
*   **Destino**: Un bucket específico en Google Cloud Storage.
*   **Protocolo**: gRPC (a través de la API de Google Storage).
*   **Propósito de Negocio**: **Resiliencia y Auditoría (Dead-Letter Queue)**. Asegura que ningún dato se pierda. Si una transacción no puede ser procesada, se archiva en GCS para su posterior análisis manual o reprocesamiento, garantizando la integridad del negocio.

**6. Conexión: Analistas / Herramientas de BI → Google BigQuery**
*   **Origen**: Herramientas de Business Intelligence (p. ej., Looker, Tableau), notebooks de analistas, u otras aplicaciones.
*   **Destino**: Las tablas de datos de negocio en Google BigQuery.
*   **Protocolo**: API REST/HTTP de BigQuery, JDBC/ODBC.
*   **Propósito de Negocio**: **Generación de Insights**. Es el punto donde el valor de los datos se materializa. Los datos procesados se utilizan para crear dashboards, informes y análisis que responden a preguntas de negocio y guían la estrategia de la empresa.
