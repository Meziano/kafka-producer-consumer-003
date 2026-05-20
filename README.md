# Sending and Reading object using a schema from schema-registry
In this step, we will use an `.avsc` or `Avro` file to describe a **Person**.
We remove the Person Java-record from the `model` package and the package itself.
We need also to remove the Serializer and Deserializer as the clients, the producer & the consumer, will now use the schema to serialise and deserialize the byte[] they send or read.  
The producer and consumer class must be of course amended adequately.

## needed dependecies and repositories 

We need to add the following dependencies to be able to work with `Avro`:
```xml
<dependency>
   <groupId>io.confluent</groupId>
   <artifactId>kafka-avro-serializer</artifactId>
</dependency>
<dependency>
   <groupId>io.confluent</groupId>
   <artifactId>kafka-schema-registry-client</artifactId>
   <version>${confluent.version}</version>
</dependency>
<dependency>
   <groupId>org.apache.avro</groupId>
   <artifactId>avro</artifactId>
   <version>1.11.0</version>
</dependency>
```
We need also to add the repository as some of the dependencies above are located in there:
```xml
<repositories>
   <repository>
      <id>confluent</id>
      <url>https://packages.confluent.io/maven/ </url>
   </repository>
</repositories>
``` 
We don't forget to add to ``<properties>``:
```xml
<properties>
    ..
    <confluent.version>8.2.0</confluent.version>
</properties>
```

## Working with Avro

To be able to work with `Avro` we need schema, an `.avsc` file and a plugin to generate a source class from it.   
### Adding the Maven Avro plugin
Let's add Maven's Avro Plugin `avro-maven-plugin` to `pom.xml` 
```xml
<plugin>
  <groupId>org.apache.avro</groupId>
  <artifactId>avro-maven-plugin</artifactId>
  <version>1.12.1</version>
  <executions>
    ...
  </executions>
</plugin>
```

### configuring Maven's Avro Plugin

Let's now configure this plugin adequately:
```xml
<plugin>
  <groupId>org.apache.avro</groupId>
  <artifactId>avro-maven-plugin</artifactId>
  ...
  <executions>
    <execution>
      <id>schemas</id>
      <phase>generate-sources</phase>
      <goals>
        <goal>schema</goal>
        <goal>protocol</goal>
        <goal>idl-protocol</goal>
      </goals>
      <configuration>
        <sourceDirectory>${project.basedir}/src/main/resources/</sourceDirectory>
        <outputDirectory>${project.basedir}/src/main/java/</outputDirectory>
        <stringType>String</stringType>
      </configuration>
    </execution>
  </executions>  
</plugin>
```
With `<sourceDirectory>` we tell the plugin where to find `.avsc` files and with `<outputDirectory>` where to put the generated source files.
With `<stringType>String</stringType>` we instruct the plugin to use Java String rather than `utf8` which led to exceptions in the generated classes.

### Adding a schema as Avro file

We put the file `person.avsc` under `src/main/resources/avro-schemas`.
Here is our `person.avsc` file:
```avroidl
{
  "type": "record",
  "namespace": "de.meziane.kafka.model",
  "name": "Person",
  "fields": [
    { "name": "name", "type": "string" },
    { "name": "address", "type": "string" },
    { "name": "age", "type": "int" }
  ]
}
```
With `"namespace": "de.meziane.kafka.model"` we are telling the `avro-maven-plugin` to put the generated class from the `.avsc` file in the `model` package. As this package doesn't exist (we removed it), it will be automatically created.
### Generating sources files from Avro schemas
The `avro-maven-plugin` has a unique execution `generate-sources`.
Let's now generate a source class from the `.avsc` file:
```shell
$ mvn generate-sources
[INFO] Scanning for projects...
[INFO] 
[INFO] ----------< de.meziane.kafka-stream:kafka-producer-consumer >-----------
[INFO] Building kafka-producer-consumer 0.0.1-SNAPSHOT
[INFO]   from pom.xml
[INFO] --------------------------------[ jar ]---------------------------------
[INFO] 
[INFO] --- avro:1.12.1:schema (schemas) @ kafka-producer-consumer ---
[INFO] 
[INFO] --- avro:1.12.1:protocol (schemas) @ kafka-producer-consumer ---
[INFO] 
[INFO] --- avro:1.12.1:idl-protocol (schemas) @ kafka-producer-consumer ---
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
[INFO] ------------------------------------------------------------------------
[INFO] Total time:  2.471 s
[INFO] Finished at: 2026-05-19T11:20:34+02:00
[INFO] ------------------------------------------------------------------------
```
A `model` package has been created and a new `Person.java` class has been generated under it as depicted:

<figure> 
  <img src="./generated-source-from-avro-file.png" alt="generated source from .avsc file">
  <figcaption>Figure 1 Generated source from avro file.</figcaption> 
</figure>

## Adding the schema-registry service    
In the `docker-compose.yml` file we also add a new service: ``
```yaml
schema-registry:
  image: confluentinc/cp-schema-registry:8.2.0
  hostname: schema-registry
  container_name: schema-registry
  depends_on:
    - kafka-broker
  ports:
    - 8081:8081
  environment:
    SCHEMA_REGISTRY_HOST_NAME: schema-registry
    SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
    SCHEMA_REGISTRY_DEBUG: true
    SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: PLAINTEXT://kafka-broker:29092
```
## Registering the avro schema
We start the services from the `docker-compose.yml`, 
```shell
MacBook-Pro-von-Meziane:kafka-producer-consumer-003 meziano$ docker ps
CONTAINER ID   IMAGE                                   COMMAND                  CREATED         STATUS         PORTS                                         NAMES
0de4839e33eb   confluentinc/cp-schema-registry:8.2.0   "/etc/confluent/dock…"   5 seconds ago   Up 3 seconds   0.0.0.0:8081->8081/tcp, [::]:8081->8081/tcp   schema-registry
c93ff3e86abd   apache/kafka:4.0.2                      "/__cacert_entrypoin…"   5 seconds ago   Up 4 seconds   0.0.0.0:9092->9092/tcp, [::]:9092->9092/tcp   kafka-container
MacBook-Pro-von-Meziane:kafka-producer-consumer-003 meziano$ 
```
As we can seen we have now a second container `schema-registry`.
To register the schema contained in `.avsc` we use **jq**.
```shell
jq -Rs '{schema: .}' src/main/resources/avro-schemas/person.avsc | \
curl -X POST "http://localhost:8081/subjects/person-value/versions" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d @-
```
We save this command under `/scripts/register-person-schema.sh` in the project's root directory make it executable and execute it in the terminal:
```shell
MacBook-Pro-von-Meziane:kafka-producer-consumer-003 meziano$ chmod +x ./scripts/register-person-schema.sh 
MacBook-Pro-von-Meziane:kafka-producer-consumer-003 meziano$ ls -lha ./scripts/ 
total 8
drwxr-xr-x@  3 meziano  staff    96B May 19 12:27 .
drwxr-xr-x  18 meziano  staff   576B May 19 12:30 ..
-rwxr-xr-x@  1 meziano  staff   208B May 19 12:27 register-person-schema.sh
MacBook-Pro-von-Meziane:kafka-producer-consumer-003 meziano$ ./scripts/register-person-schema.sh 
{"id":1,"version":1,"guid":"4c3391ad-811d-5bc6-6473-dacbd437370f","schemaType":"AVRO","schema":"{\"type\":\"record\",\"name\":\"Person\",\"namespace\":\"de.meziane.kafka.model\",\"fields\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"address\",\"type\":\"string\"},{\"name\":\"age\",\"type\":\"int\"}]}"}
MacBook-Pro-von-Meziane:kafka-producer-consumer-003 meziano$ 
```
In a browser: http://localhost:8081/schemas will show:

<figure> 
  <img src="./requesting-schemas-in-a-browser.png" alt="schemas in schema-registry">
  <figcaption>Figure 2 The schema-registry</figcaption> 
</figure>

Now we have to pass the producer and consumer.
The producer still use the template to send a `ProducerRecord<String, Person>` or simply a `Person`:
```java
public void sendMessage(String topic, String key, Person person) {
    ProducerRecord<String, Person> record = new ProducerRecord<>("persons", key, person);
//  kafkaTemplate.send(topic, person) ;
    kafkaTemplate.send(record);
}
```
The consumer in contrary gets always a `ConsumerRecord<String, Person>` independently the producer sends `Person` or a `ProducerRecord`  
```java
@Slf4j
@Service
public class PersonConsumer {
    @KafkaListener(topics = "persons", groupId = "persons-group")
    public void listen(ConsumerRecord<String, Person> record) {
        Person person = record.value();
        log.info("key-'{}': {} lives in '{}' and is {} years old. ", record.key(), person.getName(), person.getAddress(), person.getAge());
    }
}

```
and add some configurations to àpplication.yml` to instruct **Kafka** to use the right serializer and deserializer:  
```shell
  consumer:
    key-deserializer: "org.apache.kafka.common.serialization.StringDeserializer"
    value-deserializer: "io.confluent.kafka.serializers.KafkaAvroDeserializer"
  producer:
    key-serializer: "org.apache.kafka.common.serialization.StringSerializer"
    value-serializer: "io.confluent.kafka.serializers.KafkaAvroSerializer"
  properties:
    schema.registry.url: "http://localhost:8081"
    specific.avro.reader: true
```
> ⚠️ **NOTE:**
> The producer does not send *a Java Person object*, but rather a Kafka record containing the `Person` as its value.  
`KafkaTemplate.send(topic, person)` internally constructs a record and serializes the value using the configured Avro serializer; consequently, on the Kafka side, the consumer receives a `ConsumerRecord<String, Person>`, because Kafka always transports records never just *naked* objects.   
The declaration `KafkaTemplate<String, Person>` merely signals to Spring: "The value of this message is a `Person` object.  
The template then handles the packaging into a Kafka record and the serialization of the value via the `KafkaAvroSerializer`.  
A Kafka record typically comprises a *key*, a *value*, a *partition*, an *offset*, a *topic*, and *headers*.  
For this reason, the *actual* transport unit is always a `ProducerRecord` or `ConsumerRecord`—even if, within our code, we are merely  passing the domain object itself.
On the receiving side, Kafka deserializes the payload back into a `Person` object, but the result is delivered encapsulated within  a Kafka record. Therefore, if we configure our listener method to accept a `ConsumerRecord<String, Person>`, we will directly receive 
the complete Kafka record, including `record.value()` as a `Person` object.

## Starting the App
Now we have 
- a Kafka-Broker and a schema-registry services running as Docker containers
- generated a 'Person`source class
- registered the schema from `person.avsc`
We start the application and observe the output. Among other things the `ConsumerConfig` can be seen in the output:
```shell
026-05-20T12:19:18.954+02:00  INFO 23432 --- [kafka-producer-consumer] [           main] o.a.kafka.common.config.AbstractConfig   : ConsumerConfig values: 
	allow.auto.create.topics = true
	..
	bootstrap.servers = [localhost:9092]
	..
	group.id = persons-group
	..
	key.deserializer = class org.apache.kafka.common.serialization.StringDeserializer
	..
	value.deserializer = class io.confluent.kafka.serializers.KafkaAvroDeserializer
2026-05-20T12:19:19.024+02:00  INFO 23432 --- [kafka-producer-consumer] [           main] o.a.k.c.t.i.KafkaMetricsCollector        : initializing Kafka metrics collector
2026-05-20T12:19:19.284+02:00  INFO 23432 --- [kafka-producer-consumer] [           main] o.a.kafka.common.config.AbstractConfig   : KafkaAvroDeserializerConfig values: 
	auto.register.schemas = true
	..
	context.name.strategy = class io.confluent.kafka.serializers.context.NullContextNameStrategy
	..
	id.compatibility.strict = true
	
	key.schema.id.deserializer = class io.confluent.kafka.serializers.schema.id.DualSchemaIdDeserializer
	key.schema.id.serializer = class io.confluent.kafka.serializers.schema.id.PrefixSchemaIdSerializer
	key.subject.name.strategy = class io.confluent.kafka.serializers.subject.TopicNameStrategy
	..
	schema.registry.ssl.truststore.type = JKS
	schema.registry.url = [http://localhost:8081]
	schema.registry.url.randomize = false
	specific.avro.key.type = null
	specific.avro.reader = true
	specific.avro.value.type = null
	use.latest.version = false
	use.latest.with.metadata = null
	use.schema.id = -1
	value.schema.id.deserializer = class io.confluent.kafka.serializers.schema.id.DualSchemaIdDeserializer
	value.schema.id.serializer = class io.confluent.kafka.serializers.schema.id.PrefixSchemaIdSerializer
	value.subject.name.strategy = class io.confluent.kafka.serializers.subject.TopicNameStrategy

2026-05-20T12:19:21.149+02:00  INFO 23432 --- [kafka-producer-consumer] [ntainer#0-0-C-1] o.a.k.c.c.internals.ConsumerUtils        : Setting offset for partition persons-0 to the committed offset FetchPosition{offset=529, offsetEpoch=Optional.empty, currentLeader=LeaderAndEpoch{leader=Optional[localhost:9092 (id: 1 rack: null isFenced: false)], epoch=56}}
2026-05-20T12:19:21.157+02:00  INFO 23432 --- [kafka-producer-consumer] [ntainer#0-0-C-1] o.s.k.l.KafkaMessageListenerContainer    : persons-group: partitions assigned: [persons-0]
..	
```
At this stage, we should check that:
* the consumer properties (bootstrap‑servers, group‑id, deserializers, schema registry) are correct
* the consumer group is properly assigned to the expected partition `persons-0`
* the offset from which it is starting (529 here), and that behavior is desired

The Kafka‑Spring‑Boot setup is correctly wired and connected. 
The next step is just to send messages to `persons` and observe consumption.
We send a `POST-Request` to the `ProducerController` from **postman**.

In the output the producer we can now see the values of the `ProducerConfig` 

```shell
2026-05-20T12:50:51.431+02:00  INFO 23432 --- [kafka-producer-consumer] [nio-8080-exec-1] o.a.kafka.common.config.AbstractConfig   : ProducerConfig values: 
	..
	bootstrap.servers = [localhost:9092]
	..
	client.id = kafka-producer-consumer-producer-1
	..
	key.serializer = class org.apache.kafka.common.serialization.StringSerializer
	..	
	value.serializer = class io.confluent.kafka.serializers.KafkaAvroSerializer

```
Finally, the consumer outputs the read records. 
```shell
2026-05-20T12:50:52.939+02:00  INFO 23432 --- [kafka-producer-consumer] [ntainer#0-0-C-1] d.meziane.kafka.consumer.PersonConsumer  : key-'0': Anna Müller lives in 'Musterstraße 12, 65183 Wiesbaden, Germany' and is 34 years old. 
```
In this case a single record as we changed the `CsvReader` class to return a random number of rows.   
```java
public class CsvReader {

  public static List<Person> readPersons(Path csvPath) throws IOException {
    CSVFormat format = CSVFormat.DEFAULT.builder()
            .setHeader()
            .setSkipHeaderRecord(true)
            .get();
    List<Person> persons = new ArrayList<>();
    ..
    if (persons.isEmpty()) return persons;
    int randomRowCount = ThreadLocalRandom.current().nextInt(1, persons.size() + 1);
    return new ArrayList<>(persons.subList(0, randomRowCount));
  }
}
```