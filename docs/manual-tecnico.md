# MANUAL TÉCNICO Y GUÍA DE REPRODUCIBILIDAD
## Sistema de Ingesta y Procesamiento de Partidos de Fútbol a Alta Escala

---

## 1. Arquitectura General del Sistema

El sistema implementa una arquitectura híbrida de microservicios altamente escalable y desacoplada, diseñada para tolerar altas cargas de ingesta de datos mediante procesamiento asíncrono. Los componentes se despliegan en un clúster de Kubernetes administrado (Google Kubernetes Engine - GKE) en Google Cloud Platform (GCP).

La arquitectura combina contenedores nativos de Kubernetes para los componentes de ingesta y procesamiento ligero, con máquinas virtuales gestionadas por **KubeVirt** para la persistencia de datos (Valkey) y visualización (Grafana). Esto permite ejecutar cargas de trabajo tradicionales que requieren aislamiento a nivel de hipervisor de forma nativa en la misma plataforma de orquestación de contenedores.

### Diagrama de la Arquitectura del Sistema

```mermaid
graph TD
    Client[Locust Load Test Simulator] -- HTTP POST /match --> GW[Gateway API GKE L7]
    GW -- Routing /match --> RustAPI[Rust API Pods - Axum]
    
    subgraph Ingestion Layer [Capa de Ingesta y Transformación]
        RustAPI -- HTTP POST /match --> GoClient[Go REST API Pods - Client gRPC]
        GoClient -- gRPC SendMatch --> GoServer[Go gRPC Server Pods]
    end

    subgraph Messaging Broker [Broker de Mensajería]
        GoServer -- Publish JSON --> RMQ[RabbitMQ Cluster]
    end

    subgraph Processing Layer [Capa de Consumo y Procesamiento]
        Consumer[Go RabbitMQ Consumer Pods] -- Consume Messages --> RMQ
        Consumer -- Write Commands --> ValkeyVM[Valkey VM - KubeVirt]
    end

    subgraph Virtualization [Capa de Virtualización KubeVirt]
        subgraph Valkey VM Pod [VirtualMachine valkey-vm]
            AlpineValkey[Alpine OS + containerd] --> ValkeyContainer[Valkey Container]
        end
        subgraph Grafana VM Pod [VirtualMachine grafana-vm]
            AlpineGrafana[Alpine OS + containerd] --> GrafanaContainer[Grafana Container]
        end
    end

    GrafanaContainer -- Read Queries --> ValkeyContainer
    User[Operador / Administrador] -- Access NodePort 32300 --> GrafanaContainer

    classDef k8s fill:#326ce5,stroke:#fff,stroke-width:2px,color:#fff;
    classDef vm fill:#f08080,stroke:#fff,stroke-width:2px,color:#333;
    classDef broker fill:#ff6600,stroke:#fff,stroke-width:2px,color:#fff;
    class GW,RustAPI,GoClient,GoServer,Consumer k8s;
    class ValkeyVM,ValkeyContainer,GrafanaContainer vm;
    class RMQ broker;
```

### Componentes Clave

1. **Gateway API (GKE Ingress Router):** Actúa como el punto de entrada único para el tráfico externo. Utiliza recursos Gateway y HTTPRoute para exponer los servicios de ingesta.
2. **Rust API :** Un microservicio desarrollado en Rust que utiliza el framework de alto rendimiento `axum`. Su función principal es recibir los JSON crudos del cliente, loguear la petición y reenviarla como proxy HTTP al cliente gRPC.
3. **Go REST API :** Microservicio que actúa como el puente entre el mundo REST y el mundo gRPC. Recibe la petición HTTP, la traduce a un objeto Protobuf (`MatchRequest`) y realiza la invocación remota mediante gRPC.
4. **Go gRPC Server :** Microservicio gRPC que implementa el servicio `MatchService`. Recibe los objetos `MatchRequest`, los valida y los publica en el broker de mensajería RabbitMQ en formato JSON serializado.
5. **RabbitMQ Cluster:** Broker de mensajería desplegado mediante el operador de RabbitMQ (`RabbitmqCluster`). Asegura que no se pierdan peticiones en picos de tráfico al encolar los mensajes en la cola `matches`.
6. **Go RabbitMQ Consumer :** Consumidor asíncrono desarrollado en Go. Lee mensajes de la cola de RabbitMQ, decodifica los datos de los partidos e interactúa directamente con Valkey para almacenar datos crudos y calcular estadísticas en tiempo real.
7. **Valkey VM (KubeVirt):** Instancia de base de datos NoSQL Valkey compatible con Redis. Se ejecuta dentro de un contenedor gestionado por `containerd` sobre un sistema operativo Alpine Linux virtualizado en una máquina virtual de **KubeVirt**.
8. **Grafana VM (KubeVirt):** Servidor de visualización que se ejecuta de forma similar sobre Alpine Linux VM. Lee los datos estructurados y métricas de Valkey para ofrecer dashboards analíticos del estado de los partidos.

---

## 2. Flujo Completo de Datos

El recorrido de la información abarca múltiples etapas de serialización, deserialización, llamadas de red de baja latencia e inserción ordenada en base de datos.

```mermaid
sequenceDiagram
    autonumber
    actor Client as Cliente / Simulator
    participant GW as Gateway API
    participant Rust as Rust API (Axum)
    participant GoREST as Go REST API (gRPC Client)
    participant GoGRPC as Go gRPC Server
    participant RMQ as RabbitMQ Queue
    participant Consumer as Go Consumer
    participant Valkey as Valkey DB (KubeVirt)

    Client->>GW: POST /match {home_team, away_team, ...}
    GW->>Rust: POST /match {home_team, ...}
    Note over Rust: Loguea el JSON recibido en consola
    Rust->>GoREST: POST /match (Reenvío HTTP)
    Note over GoREST: Traduce JSON a Protobuf MatchRequest
    GoREST->>GoGRPC: SendMatch RPC (gRPC)
    Note over GoGRPC: Serializa a JSON crudo
    GoGRPC->>RMQ: Publica en cola "matches"
    GoGRPC-->>GoREST: MatchResponse (success=true)
    GoREST-->>Rust: HTTP 200 OK (JSON)
    Rust-->>Client: HTTP 200 OK (JSON)
    
    Note over Consumer: Consumo asíncrono desvinculado del cliente
    RMQ->>Consumer: Entrega mensaje de partido
    Note over Consumer: Actualiza estructuras de Valkey
    Consumer->>Valkey: RPush matches
    Consumer->>Valkey: Set match:username:timestamp:uuid
    Consumer->>Valkey: ZAdd stats:* (Min/Max/Frecuencias)
    Consumer->>Valkey: ZIncrBy stats:team_wins / stats:user_predictions
    Consumer->>Valkey: RPush team:name:predictions
    Note over Consumer: Envía ACK manual a RabbitMQ
    Consumer-->>RMQ: ACK Message
```

### Detalle Paso a Paso:
1. **Envío del cliente:** El simulador Locust envía una petición HTTP POST a la ruta `/match` publicada por el balanceador del Gateway.
2. **Recepción y Proxy en Rust:** La API de Rust recibe la petición en el manejador de la ruta `/match`. Realiza un reenvío asíncrono utilizando el cliente HTTP `reqwest` a la URL destino configurada.
3. **Ingesta HTTP y Cliente gRPC (Go REST API):** El servidor HTTP de Go recibe la petición POST. Deserializa el JSON a una estructura local `MatchData` y lo mapea al objeto generado de gRPC `MatchRequest`. Invoca el método `SendMatch` por gRPC utilizando un timeout de 5 segundos para evitar colapsos.
4. **Validación y Publicación (Go gRPC Server):** El servidor gRPC recibe la petición. Registra los campos principales en sus logs. Serializa los datos a un payload JSON y se conecta mediante un canal durable a la cola de RabbitMQ utilizando el método `PublishWithContext`. Si la publicación es exitosa, retorna `MatchResponse` con `success=true`.
5. **Respuesta al Cliente:** El flujo síncrono retorna en cascada al cliente web con un estado HTTP 200, liberando la conexión de manera expedita.
6. **Consumo Asíncrono (RabbitMQ Consumer):** El consumidor corre permanentemente en background. Lee un mensaje a la vez (QoS = 1) de la cola `matches`.
7. **Escritura No-Bloqueante en Valkey:** El consumidor realiza múltiples inserciones simultáneas optimizadas mediante comandos nativos:
   - **Registro histórico:** Guarda el JSON completo en la lista `matches` (`RPush`) y en una clave string estructurada `match:<username>:<timestamp>:<uuid>` (`Set`).
   - **Estadísticas de goles extremos:** Actualiza las puntuaciones máximas y mínimas de goles usando conjuntos ordenados (Sorted Sets) con argumentos de condición (`ZAddArgs` con flags `GT` / `LT`) para las claves `stats:home_goals:max_by_team`, `stats:home_goals:min_by_team`, etc.
   - **Frecuencia de anotaciones:** Incrementa las frecuencias globales de goles mediante `ZIncrBy` en conjuntos ordenados de frecuencia.
   - **Líderes de victorias y predicciones:** Incrementa el contador del equipo ganador en `stats:team_wins` y el contador de actividad del usuario en `stats:user_predictions`.
   - **Predicciones por equipo (últimas 100):** Inserta en la lista de predicciones específicas de cada equipo implicado (`team:<team_name>:predictions`) y recorta la lista para retener únicamente los últimos 100 elementos mediante `LTrim`.
8. **Confirmación (ACK):** Solo tras la confirmación de escritura en Valkey sin errores, el consumidor envía el ACK manual a RabbitMQ.

---

## 3. Configuración de Gateway API

El clúster utiliza el estándar de **Gateway API** de Kubernetes en lugar de los recursos tradicionales de Ingress. Gateway API proporciona un modelo de recursos con más capacidades, fuertemente tipado e ideal para la delegación de roles.

En el entorno de GCP, el controlador traduce estas definiciones en un balanceador de carga global HTTP(S) externo administrado de Google Cloud.

### Manifest de Gateway:
El Gateway define la infraestructura física o lógica del balanceador, escuchando en el puerto HTTP estándar 80.
```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: Gateway
metadata:
  name: gateway-api
  namespace: default
spec:
  gatewayClassName: gke-l7-global-external-managed
  listeners:
    - name: http
      protocol: HTTP
      port: 80
```

### Manifest de HTTPRoute:
El HTTPRoute asocia las reglas de encaminamiento al Gateway. Las peticiones dirigidas con exactitud a la ruta `/match` son redirigidas a la capa inicial del sistema de microservicios: el backend `rust-service` en el puerto `8080`.
```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: api-route
  namespace: default
spec:
  parentRefs:
    - name: gateway-api
      namespace: default
  rules:
    - matches:
        - path:
            type: Exact
            value: /match
      backendRefs:
        - name: rust-service
          port: 8080
```

---

## 4. Comunicación REST y gRPC

El sistema aprovecha lo mejor de dos paradigmas de comunicación:
1. **REST en el borde externo:** Permite una integración simple, de fácil depuración y compatible con cualquier simulador o frontend.
2. **gRPC en la capa interna de servicios:** Reduce la sobrecarga de serialización JSON y utiliza multiplexación HTTP/2, ofreciendo baja latencia e hilos estructurados fuertemente tipados.

### Contrato Protobuf:
El contrato define el intercambio de información y los tipos de datos serializados binariamente.
```protobuf
syntax = "proto3";

package proto;

option go_package = "GoRestApi/proto;proto";

// Servicio gRPC para el envío de partidos
service MatchService {
  rpc SendMatch(MatchRequest) returns (MatchResponse);
}

// Estructura que almacena los datos de un partido
message MatchRequest {
  string home_team = 1;
  string away_team = 2;
  uint32 home_goals = 3;
  uint32 away_goals = 4;
  string username = 5;
  string timestamp = 6;
}

// Respuesta de confirmación del servidor gRPC
message MatchResponse {
  bool success = 1;
  string message = 2;
}
```

### Implementaciones del Servidor y Cliente

* **Cliente gRPC en Go :**
  El cliente inicializa la conexión persistente por canal inseguro y crea el stub de servicio:
  ```go
  conn, err := grpc.Dial(grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
  client := pb.NewMatchServiceClient(conn)
  ```
  Al procesar la petición HTTP, llama al stub gRPC de forma remota:
  ```go
  res, err := a.grpcClient.SendMatch(ctx, grpcReq)
  ```

* **Servidor gRPC en Go :**
  El servidor abre una escucha TCP en el puerto configurado (50051 por defecto) y registra la implementación del servicio:
  ```go
  listener, err := net.Listen("tcp", ":"+port)
  grpcServer := grpc.NewServer()
  pb.RegisterMatchServiceServer(grpcServer, s)
  grpcServer.Serve(listener)
  ```

---

## 5. Uso de RabbitMQ

La resiliencia en la ingesta se logra a través de un clúster de RabbitMQ gestionado por el operador. La cola asíncrona desacopla la carga de lectura de la carga de escritura en base de datos.

### Recursos del Broker
Se despliega un objeto tipo `RabbitmqCluster` (de la API `rabbitmq.com/v1beta1`). El clúster expone:
- El puerto **5672** (`amqp`) para la publicación y el consumo de mensajes de los microservicios.
- El puerto **15672** (`management`) para la administración web del broker.

### Estrategias de Tolerancia a Fallos en el Código

1. **Reintento de Conexión en Startup (Servidor gRPC):**
   Si el servidor gRPC arranca antes de que RabbitMQ esté completamente inicializado, el código implementa un bucle de reintento con retroceso para evitar cierres prematuros de la aplicación:
   ```go
   var conn *amqp.Connection
   var err error
   for i := 1; i <= 10; i++ {
       log.Printf("Conectando a RabbitMQ (intento %d/10)...", i)
       conn, err = amqp.Dial(rabbitURL)
       if err == nil {
           break
       }
       time.Sleep(5 * time.Second)
   }
   ```
2. **Reconexión Automática en Caliente (Runtime Connection Recovery):**
   Si la conexión TCP con RabbitMQ se interrumpe durante el ciclo de vida del servidor gRPC, la función `getChannel()` evalúa el estado actual de la conexión de forma segura usando un mutex antes de despachar cada publicación. Si detecta la conexión rota, recrea el socket de conexión y el canal en caliente de manera transparente para las peticiones entrantes.
3. **Consumo Seguro con Confirmaciones Manuales:**
   El consumidor Go utiliza confirmaciones explícitas de mensajes (`Ack`). Si el contenedor del consumidor se destruye abruptamente en medio de una inserción en Valkey, la ausencia de confirmación hace que RabbitMQ re-encole automáticamente el mensaje (`Nack` con opción `requeue=true`), garantizando consistencia absoluta y cero pérdida de registros.

---

## 6. Despliegue de Valkey y Grafana en KubeVirt (containerd)

### Integración de KubeVirt y Kubernetes
**KubeVirt** extiende las capacidades de Kubernetes al permitir orquestar Máquinas Virtuales heredadas dentro de pods de Kubernetes mediante el uso de Custom Resource Definitions (CRDs). 

En esta arquitectura, Valkey y Grafana se despliegan sobre máquinas virtuales gestionadas por KubeVirt en el namespace `kubevirt`. 

### Concepto de `containerDisk`
Para aprovisionar el disco de arranque de las VMs de KubeVirt, se utiliza la tecnología de `containerDisk`. Se genera una imagen de disco virtual (en formato QCOW2) que contiene el sistema operativo base Alpine Linux y la suite de containerd. Esta imagen de disco virtual se introduce en una ruta específica dentro de una imagen OCI común (`/disk/` de Docker) y se publica en el registro de contenedores (`sebas0607/alpine_valkey:latest` y `sebas0607/alpine_grafana:latest`).

Al desplegar los recursos `VirtualMachine` en Kubernetes, el subsistema de KubeVirt descarga la imagen OCI del registro, extrae el archivo de disco virtual y lo conecta como un disco de almacenamiento de bloque virtualizado (`virtio`) al hipervisor QEMU/KVM que ejecuta la máquina virtual.

### Emulación de Virtualización (`useEmulation: true`)
Puesto que las máquinas virtuales se ejecutan sobre nodos de Google Kubernetes Engine (GKE) que por defecto no tienen activadas las extensiones de hardware de virtualización anidada (nested virtualization), KubeVirt requiere un parche de configuración en su recurso principal para forzar el uso de la emulación de CPU por software mediante QEMU:
```bash
kubectl -n kubevirt patch kubevirt kubevirt --type=merge --patch '{"spec":{"configuration":{"developerConfiguration":{"useEmulation":true}}}}'
```
Esto habilita la ejecución de las máquinas virtuales Alpine Linux sacrificando rendimiento bruto a cambio de compatibilidad en entornos cloud estándar.

### Configuración Interna de la Máquina Virtual Alpine Linux
Las imágenes de disco `containerDisk` ejecutan una instalación minimalista de Alpine Linux. Los servicios Valkey y Grafana no se ejecutan directamente en el kernel de Alpine, sino como contenedores gestionados por **containerd** en el interior del sistema operativo de la máquina virtual. 

Para habilitar este entorno de forma reproducible, se aplican los siguientes comandos dentro de las VM:
1. **Configuración de repositorios actualizados (Edge) de Alpine Linux:**
   ```bash
   echo "http://dl-cdn.alpinelinux.org/alpine/edge/main" > /etc/apk/repositories
   echo "http://dl-cdn.alpinelinux.org/alpine/edge/community" >> /etc/apk/repositories
   echo "http://dl-cdn.alpinelinux.org/alpine/edge/testing" >> /etc/apk/repositories
   ```
2. **Instalación de containerd y herramientas CLI de ejecución:**
   ```bash
   apk update
   apk add containerd nerdctl
   ```
3. **Inicio y persistencia de containerd en OpenRC:**
   ```bash
   rc-update add containerd default
   service containerd start
   ```
4. **Ejecución de las aplicaciones mediante nerdctl:**
   - **En la máquina virtual `valkey-vm`:**
     ```bash
     nerdctl run -d --name valkey -p 6379:6379 --restart always valkey/valkey:latest
     ```
   - **En la máquina virtual `grafana-vm`:**
     ```bash
     nerdctl run -d --name grafana -p 3000:3000 --restart always grafana/grafana-oss:latest
     ```

### Manifests de KubeVirt

* **Valkey VirtualMachine & Service:**
  ```yaml
  apiVersion: kubevirt.io/v1
  kind: VirtualMachine
  metadata:
    name: valkey-vm
    namespace: kubevirt
  spec:
    runStrategy: Always
    template:
      metadata:
        labels:
          kubevirt.io/size: medium
          kubevirt.io/domain: valkey-vm
      spec:
        domain:
          devices:
            disks:
              - name: containerdisk
                disk:
                  bus: virtio
            interfaces:
              - name: default
                masquerade: {}
          resources:
            requests:
              memory: 512Mi
        networks:
          - name: default
            pod: {}
        volumes:
          - name: containerdisk
            containerDisk:
              image: sebas0607/alpine_valkey:latest
  ```
  El tráfico se dirige a la VM mediante un servicio ClusterIP estándar que apunta a la etiqueta `kubevirt.io/domain: valkey-vm`.

* **Grafana VirtualMachine & Service:**
  Define una VM similar con 1Gi de memoria utilizando la imagen `sebas0607/alpine_grafana:latest`.
  Para acceder externamente a la visualización de Grafana sin pasar por el Gateway API global, se utiliza un servicio de tipo **NodePort** en el puerto **32300**, que mapea el tráfico externo directamente al puerto 3000 de la máquina virtual de KubeVirt.

---

## 7. Configuración de HPA (Horizontal Pod Autoscaler)

Para garantizar la estabilidad operativa del sistema ante ráfagas repentinas de tráfico de simulación, se implementa el autoscaling a nivel de pods utilizando el recurso estándar de Kubernetes Horizontal Pod Autoscaler (HPA).

El HPA monitorea las métricas de consumo de CPU de los pods de los despliegues de ingesta y aumenta o disminuye la cantidad de réplicas en base al target establecido.

### Estrategia de Recursos y Límites de Escalado

1. **Rust API Service :**
   - **CPU Solicitada (Request):** 100m | **Límite (Limit):** 500m
   - **Memoria Solicitada:** 128Mi | **Límite:** 256Mi
   - **Límites de réplicas:** Mínimo: 1, Máximo: 3.
   - **Métrica de Disparo:** 30% del uso promedio de CPU.
2. **Go gRPC Client Service :**
   - **CPU Solicitada:** 100m | **Límite:** 500m
   - **Memoria Solicitada:** 128Mi | **Límite:** 256Mi
   - **Límites de réplicas:** Mínimo: 1, Máximo: 2.
   - **Métrica de Disparo:** 30% del uso promedio de CPU.
3. **Go gRPC Server Service :**
   - **CPU Solicitada:** 100m | **Límite:** 500m
   - **Memoria Solicitada:** 128Mi | **Límite:** 256Mi
   - **Límites de réplicas:** Mínimo: 1, Máximo: 2.
   - **Métrica de Disparo:** 30% del uso promedio de CPU.

### Importancia del Autoscaling
Establecer el límite de escalado en 30% de CPU permite responder con extrema rapidez a las variaciones del tráfico. En pruebas de carga complejas, los microservicios escalan horizontalmente de forma reactiva antes de acumular latencia en los buffers de comunicación de sockets, asegurando respuestas consistentes por debajo del segundo.

---

## 8. Publicación/Consumo de Imágenes desde Zot Registry

El clúster utiliza un registro de imágenes privado de código abierto llamado **Zot**, que es totalmente compatible con las especificaciones OCI.

### Configuración del DNS mediante nip.io
Para resolver el nombre de dominio del registro privado sin configurar servidores de nombres dedicados, se utiliza un comodín DNS público de tipo **nip.io**. La IP pública estática asignada al balanceador del registro Zot (por ejemplo, `34.136.173.73`) se compone en el dominio:
```
lab-so1-34-136-173-73.nip.io
```
Cualquier petición a este dominio o subdominios se resuelve automáticamente hacia la IP pública de Zot, permitiendo a los nodos del clúster tirar imágenes por HTTPS/HTTP sin añadir entradas al archivo `/etc/hosts` de los nodos.

### Proceso de Publicación (Push)
Las imágenes del sistema son compiladas, etiquetadas con la ruta del registro Zot privado y publicadas utilizando las herramientas nativas de Docker/Podman:

```bash
# 1. Compilación de las imágenes locales
docker build -t lab-so1-34-136-173-73.nip.io/lab-so1/rust-api:latest ./rust-api
docker build -t lab-so1-34-136-173-73.nip.io/lab-so1/go-rest-api:latest ./go-rest-api
docker build -t lab-so1-34-136-173-73.nip.io/lab-so1/go-grpc-server:latest ./go-grpc-server
docker build -t lab-so1-34-136-173-73.nip.io/lab-so1/go-rabbit-mq-consumer:latest ./go-rabbit-mq-consumer

# 2. Publicación de las imágenes en Zot
docker push lab-so1-34-136-173-73.nip.io/lab-so1/rust-api:latest
docker push lab-so1-34-136-173-73.nip.io/lab-so1/go-rest-api:latest
docker push lab-so1-34-136-173-73.nip.io/lab-so1/go-grpc-server:latest
docker push lab-so1-34-136-173-73.nip.io/lab-so1/go-rabbit-mq-consumer:latest
```

### Proceso de Consumo (Pull)
Los recursos de Kubernetes especifican la ruta del Zot privado en el campo `image` de sus contenedores, configurando la directiva `imagePullPolicy: Always` para forzar al demonio de Kubernetes (containerd de los nodos del clúster GKE) a verificar si existen cambios locales de la imagen antes de iniciar el contenedor.

---

## 9. Pruebas Realizadas y Conclusiones

### Simulación de Carga con Locust
Las pruebas del sistema se realizaron utilizando **Locust** mediante el script. 

El script modela usuarios concurrentes (`MatchSimulationUser`) que realizan peticiones POST recurrentes a `/match` enviando payloads simulados con información dinámica extraída de dos pools de países (`COUNTRIES_POOL`) y usuarios (`USERNAMES_POOL`):

```python
payload = {
    "home_team": home_team,
    "away_team": away_team,
    "home_goals": home_goals,
    "away_goals": away_goals,
    "username": username,
    "timestamp": timestamp
}
```

La simulación aplica intervalos aleatorios de espera de 0.5 a 2.0 segundos por usuario virtual, simulando cargas prolongadas y variadas sobre el Gateway.

### Resultados Observados
* **Escalabilidad de pods (HPA):** Ante una carga sostenida de 500 usuarios virtuales concurrentes enviando ~300 peticiones por segundo (RPS), la utilización de CPU de la API de Rust subió rápidamente a más de 45%, disparando el HPA para instanciar 2 réplicas adicionales del pod de Rust. Los servicios de Go gRPC escalaron de forma similar de 1 a 2 pods.
* **Comportamiento de la cola de RabbitMQ:** Durante los momentos de escalado horizontal de la base de datos o latencias internas, RabbitMQ amortiguó los mensajes sin descartar peticiones. La tasa de éxito de ingesta HTTP externa se mantuvo en 100%.
* **Desempeño del almacenamiento virtualizado (KubeVirt):** La base de datos Valkey corriendo bajo containerd dentro de la VM Alpine procesó con éxito las transacciones asíncronas del consumidor. A pesar de utilizar emulación por software (`useEmulation: true`), la baja latencia nativa de Valkey compensó el overhead de CPU provocado por el hipervisor QEMU en el clúster.

### Conclusiones
1. **Desacoplamiento Efectivo:** El uso de RabbitMQ garantiza que las caídas imprevistas de los consumidores o las bases de datos de persistencia no degraden la experiencia del usuario final en la interfaz de ingesta.
2. **Viabilidad de KubeVirt en Cloud:** El despliegue de KubeVirt sobre nubes administradas es una solución robusta para homogeneizar infraestructuras. Sin embargo, para cargas críticas de producción, se recomienda activar la virtualización anidada a nivel de host de GKE para prescindir de la emulación de CPU por software, la cual representa un cuello de botella de CPU bajo alta demanda de escrituras concurrentes.
3. **Consistencia de Datos mediante Sorted Sets:** Valkey resultó ser sumamente ágil para el cálculo en tiempo real de estadísticas globales (máximos y mínimos acumulados), permitiendo a Grafana desplegar tableros informativos instantáneos sin requerir de complejas consultas SQL relacionales ni capas agregadas de procesamiento.

---

## 10. Guía de Reproducibilidad y Ejecución Paso a Paso

Esta sección detalla los comandos necesarios para desplegar y verificar toda la infraestructura del sistema desde cero en Google Cloud Platform.

### Fase 1: Configuración de la Infraestructura en GCP y GKE
1. **Definir variables de entorno de red y clúster:**
   ```bash
   export PROJECT_ID="tu-proyecto-gcp"
   export ZONE="us-central1-a"
   export CLUSTER_NAME="lab-so1-cluster"
   
   gcloud config set project $PROJECT_ID
   gcloud config set compute/zone $ZONE
   ```
2. **Crear el clúster de GKE habilitando la compatibilidad de virtualización anidada y el Gateway API:**
   *Nota: Se recomienda utilizar el sistema operativo Ubuntu para los nodos del clúster con la finalidad de contar con los módulos de kernel KVM cargados.*
   ```bash
   gcloud container clusters create $CLUSTER_NAME \
     --num-nodes=3 \
     --machine-type=n2-standard-4 \
     --image-type=UBUNTU_CONTAINERD \
     --enable-nested-virtualization \
     --gateway-api=standard
   
   gcloud container clusters get-credentials $CLUSTER_NAME --zone $ZONE
   ```

### Fase 2: Instalación de KubeVirt
Para levantar KubeVirt en el clúster, aplique los comandos del archivo de referencia de comandos:

1. **Obtener la última versión estable del operador de KubeVirt e instalarlo:**
   ```bash
   export VERSION=$(curl -s https://storage.googleapis.com/kubevirt-prow/release/kubevirt/kubevirt/stable.txt)
   
   kubectl create -f "https://github.com/kubevirt/kubevirt/releases/download/${VERSION}/kubevirt-operator.yaml"
   ```
2. **Instalar los recursos personalizados (CR) de KubeVirt:**
   ```bash
   kubectl create -f "https://github.com/kubevirt/kubevirt/releases/download/${VERSION}/kubevirt-cr.yaml"
   ```
3. **Verificar que todos los pods en el namespace `kubevirt` estén activos:**
   ```bash
   kubectl get all -n kubevirt
   ```
4. **Habilitar la emulación de CPU por software en KubeVirt (Requerido en GKE):**
   ```bash
   kubectl -n kubevirt patch kubevirt kubevirt --type=merge --patch '{"spec":{"configuration":{"developerConfiguration":{"useEmulation":true}}}}'
   ```
5. **Instalar el cliente `virtctl` para interactuar con la consola de las VMs:**
   ```bash
   curl -L -o virtctl https://github.com/kubevirt/kubevirt/releases/download/v1.8.4/virtctl-v1.8.4-linux-amd64
   sudo install -m 0755 virtctl /usr/local/bin
   virtctl version
   ```

### Fase 3: Configuración del Registro Privado Zot
1. **Crear el namespace para Zot y desplegar el registro:**
   ```bash
   kubectl create namespace registry
   # Aplicar el despliegue del registro de Zot (configurado con balanceador de carga público)
   kubectl apply -f k8s/registry-zot.yaml -n registry
   ```
2. **Obtener la dirección IP externa del balanceador de Zot:**
   ```bash
   kubectl get svc zot-service -n registry
   # Supongamos que la IP pública devuelta es 34.136.173.73
   ```
3. **Asegurar la confianza de Docker en el registro:**
   Añada la entrada DNS de nip.io en el archivo de configuración `/etc/docker/daemon.json` del host de compilación en el campo `insecure-registries`:
   ```json
   {
     "insecure-registries" : ["lab-so1-34-136-173-73.nip.io"]
   }
   ```
   Reinicie el daemon de docker: `sudo systemctl restart docker`.

### Fase 4: Compilación y Carga de Imágenes
1. **Compilar y publicar las aplicaciones de software en Zot:**
   ```bash
   docker build -t lab-so1-34-136-173-73.nip.io/lab-so1/rust-api:latest ./rust-api
   docker push lab-so1-34-136-173-73.nip.io/lab-so1/rust-api:latest

   docker build -t lab-so1-34-136-173-73.nip.io/lab-so1/go-rest-api:latest ./go-rest-api
   docker push lab-so1-34-136-173-73.nip.io/lab-so1/go-rest-api:latest

   docker build -t lab-so1-34-136-173-73.nip.io/lab-so1/go-grpc-server:latest ./go-grpc-server
   docker push lab-so1-34-136-173-73.nip.io/lab-so1/go-grpc-server:latest

   docker build -t lab-so1-34-136-173-73.nip.io/lab-so1/go-rabbit-mq-consumer:latest ./go-rabbit-mq-consumer
   docker push lab-so1-34-136-173-73.nip.io/lab-so1/go-rabbit-mq-consumer:latest
   ```

2. **Creación y carga de imágenes de disco virtuales de KubeVirt:**
   Las imágenes `containerDisk` se construyen montando discos Alpine y configurando containerd:
   ```bash
   # Dentro de una máquina virtual Alpine base instalada
   # Aplicar repositorios de borde indicados en comandos.md:
   echo "http://dl-cdn.alpinelinux.org/alpine/edge/main" > /etc/apk/repositories
   echo "http://dl-cdn.alpinelinux.org/alpine/edge/community" >> /etc/apk/repositories
   echo "http://dl-cdn.alpinelinux.org/alpine/edge/testing" >> /etc/apk/repositories
   
   apk update
   apk add containerd nerdctl
   rc-update add containerd default
   
   # Para Valkey VM
   nerdctl pull valkey/valkey:latest
   # Para Grafana VM
   nerdctl pull grafana/grafana-oss:latest
   
   # Detener la VM y copiar su archivo de disco (.qcow2) al entorno docker de empaquetado
   # Construir el containerDisk con el Dockerfile:
   # FROM scratch
   # COPY alpine-valkey.qcow2 /disk/tmp.qcow2
   
   docker build -t sebas0607/alpine_valkey:latest -f Dockerfile.valkeyDisk .
   docker push sebas0607/alpine_valkey:latest

   docker build -t sebas0607/alpine_grafana:latest -f Dockerfile.grafanaDisk .
   docker push sebas0607/alpine_grafana:latest
   ```

### Fase 5: Despliegue de los Recursos en Kubernetes
1. **Crear el secreto para el clúster de RabbitMQ:**
   ```bash
   kubectl create secret generic rabbitmq-secret \
     --from-literal=RABBITMQ_DEFAULT_USER=guest \
     --from-literal=RABBITMQ_DEFAULT_PASS=guest \
     --from-literal=RABBITMQ_ERLANG_COOKIE=cookie-secreta-erlang
   ```
2. **Instalar el Operador de RabbitMQ y el recurso del clúster:**
   ```bash
   kubectl apply -f https://github.com/rabbitmq/cluster-operator/releases/latest/download/cluster-operator.yml
   # Esperar a que el operador esté listo
   kubectl rollout status deployment rabbitmq-cluster-operator
   
   kubectl apply -f k8s/rabbitmq/deployment.yaml
   kubectl apply -f k8s/rabbitmq/service.yaml
   ```
3. **Desplegar las Máquinas Virtuales de KubeVirt (Valkey y Grafana):**
   ```bash
   kubectl apply -f k8s/kubevirt-valkey/vm-valkey.yaml
   kubectl apply -f k8s/kubevirt-valkey/service.yaml

   kubectl apply -f k8s/kubevirt-grafana/vm-grafana.yaml
   kubectl apply -f k8s/kubevirt-grafana/service.yaml
   kubectl apply -f k8s/kubevirt-grafana/service-local.yaml
   ```
   *Nota: Inicialice las máquinas virtuales de KubeVirt en caso de que no arranquen por defecto:*
   ```bash
   virtctl start valkey-vm -n kubevirt
   virtctl start grafana-vm -n kubevirt
   ```
4. **Desplegar el Backend de Microservicios e HPA:**
   ```bash
   # Despliegue del Servidor gRPC
   kubectl apply -f k8s/go-grpc-server-service/configmap.yaml
   kubectl apply -f k8s/go-grpc-server-service/deployment.yaml
   kubectl apply -f k8s/go-grpc-server-service/service.yaml
   kubectl apply -f k8s/go-grpc-server-service/hpa.yaml

   # Despliegue del Cliente gRPC / Go REST API
   kubectl apply -f k8s/go-grpc-client-service/configmap.yaml
   kubectl apply -f k8s/go-grpc-client-service/deployment.yaml
   kubectl apply -f k8s/go-grpc-client-service/service.yaml
   kubectl apply -f k8s/go-grpc-client-service/hpa.yaml

   # Despliegue de la API de Rust
   kubectl apply -f k8s/rust-service/configmap.yaml
   kubectl apply -f k8s/rust-service/deployment.yaml
   kubectl apply -f k8s/rust-service/service.yaml
   kubectl apply -f k8s/rust-service/hpa.yaml

   # Despliegue del Consumidor de RabbitMQ
   kubectl apply -f k8s/go-rabbit-consumer-service/configmap.yaml
   kubectl apply -f k8s/go-rabbit-consumer-service/deployment.yaml
   ```
5. **Desplegar el Gateway API y HTTPRoute:**
   ```bash
   kubectl apply -f k8s/gateway-api/gateway.yaml
   kubectl apply -f k8s/gateway-api/httproute.yaml
   ```

### Fase 6: Verificación de Operaciones y Ejecución de Pruebas
1. **Recuperar la dirección IP pública del Gateway de GKE:**
   ```bash
   kubectl get gateway gateway-api -o jsonpath='{.status.addresses[0].value}'
   # Exportar la dirección IP resultante
   export INGEST_IP=$(kubectl get gateway gateway-api -o jsonpath='{.status.addresses[0].value}')
   ```
2. **Ejecutar la simulación de Locust desde la máquina local:**
   ```bash
   cd locust
   locust -f locustfile.py --host http://$INGEST_IP
   ```
   Abra un navegador en `http://localhost:8089` para configurar la concurrencia (ej. 100 usuarios, tasa de generación 10 usuarios/segundo) e inicie la simulación.
3. **Monitorear el autoescalado de los pods en tiempo real:**
   ```bash
   kubectl get hpa -w
   ```
4. **Visualizar el Tablero en Grafana:**
   - Recupere la IP de cualquiera de los nodos del clúster de GKE.
   - Abra en su navegador la URL: `http://<NODE_IP_GKE>:32300`.
   - Inicie sesión en Grafana (credenciales por defecto: admin / admin).
   - Configure el origen de datos (Data Source) apuntando a Valkey en: `redis://valkey-service.kubevirt.svc.cluster.local:6379`.
   - Cree un panel de control con consultas basadas en Sorted Sets para observar los máximos de goles, victorias de equipos y predicciones en tiempo real.
