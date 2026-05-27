# 纽约出租车出行实时分析大屏  
# NYC Taxi Trip Real-Time Analytics Dashboard

## 项目简介 | Project Overview

本项目是一个基于 Apache Flink、Kafka、MySQL 和 ECharts 的纽约出租车出行实时分析大屏项目。系统通过 Kafka 模拟实时出租车订单数据流，使用 Flink 对订单数据进行实时计算，并将计算结果写入 MySQL，最后通过 Java API 服务和 ECharts 前端页面完成可视化展示。

This project is a real-time analytics dashboard for NYC taxi trip data based on Apache Flink, Kafka, MySQL, and ECharts. Kafka is used to simulate real-time taxi trip streams. Flink processes the streaming data in real time, writes the computed results into MySQL, and visualizes the results through a Java API service and an ECharts-based dashboard.

---

## 技术栈 | Tech Stack

- Java
- Maven
- Apache Flink
- Apache Kafka
- MySQL
- ECharts
- HTML / CSS / JavaScript

---

## 核心功能 | Core Features

### M-03 5分钟订单量与平均行程时长  
### M-03 Five-Minute Order Count and Average Trip Duration

统计每 5 分钟出租车订单量、平均行程时长和乘客数合计。

Calculates taxi order count, average trip duration, and total passenger count every five minutes.

### M-04 上车热点空间分布  
### M-04 Pickup Hotspot Spatial Distribution

基于上车经纬度 `pickup_longitude` 和 `pickup_latitude` 统计上车热点区域，并在地图中展示热点分布。

Analyzes pickup hotspots based on `pickup_longitude` and `pickup_latitude`, and visualizes hotspot distribution on a map.

### M-05 上下车 OD 流向统计  
### M-05 Origin-Destination Flow Analysis

基于上下车经纬度，将出租车订单映射到不同城市区域，统计主要区域之间的出行流向。

Maps pickup and dropoff coordinates to city zones and analyzes major origin-destination travel flows.

### M-06 乘客数结构分析  
### M-06 Passenger Structure Analysis

根据 `passenger_count` 字段分析单人出行、多人成行等乘客结构及占比。

Analyzes passenger structure and the proportion of different passenger-count groups based on `passenger_count`.

### M-07 异常长时订单预警  
### M-07 Long-Duration Trip Alert

根据 `trip_duration`、上下车距离和平均速度识别异常订单，如长时间低速订单、疑似绕路订单或数据异常订单。

Detects abnormal trips based on `trip_duration`, estimated distance, and average speed, such as long-duration low-speed trips, possible detours, or abnormal data records.

### M-08 供应商服务效率对比  
### M-08 Vendor Service Efficiency Comparison

基于 `vendor_id` 对不同出租车供应商进行订单规模、平均行程时长、载客能力和稳定性对比。

Compares different taxi vendors based on `vendor_id`, including order volume, average trip duration, passenger capacity, and service stability.

---

## 项目结构 | Project Structure

```text
src/main/java/org/example/taxi
├── TaxiCsvProducer.java
├── TaxiTrip.java
├── FiveMinOrderDurationJob.java
├── FiveMinMetric.java
├── PickupHotspotJob.java
├── PickupHotspotMetric.java
├── OdFlowJob.java
├── OdFlowMetric.java
├── PassengerStructureJob.java
├── PassengerStructureMetric.java
├── LongDurationAlertJob.java
├── LongDurationAlertMetric.java
├── VendorEfficiencyJob.java
├── VendorEfficiencyMetric.java
├── GridUtil.java
├── ZoneUtil.java
├── DistanceUtil.java
└── dashboard
    └── TaxiDashboardServer.java

src/main/resources
├── taxi-dashboard.html
└── dashboard.html
````

---

## 运行前配置说明 | Configuration Before Running

本项目中的 Kafka 地址、MySQL 数据库名称、MySQL 用户名、MySQL 密码、CSV 文件路径和 Checkpoint 路径目前写在 Java 源代码中。

开发者在本地运行项目前，需要根据自己的环境修改这些配置。

Kafka address, MySQL database name, MySQL username, MySQL password, CSV file path, and local checkpoint path are currently defined in Java source code.

Developers should modify these configurations according to their own local environment before running the project.

---

### 1. Kafka 地址配置 | Kafka Configuration

需要在以下类中修改 Kafka 地址：

The Kafka broker address should be updated in the following classes:

```text
TaxiCsvProducer.java
FiveMinOrderDurationJob.java
PickupHotspotJob.java
OdFlowJob.java
PassengerStructureJob.java
LongDurationAlertJob.java
VendorEfficiencyJob.java
```

示例配置：

Example configuration:

```java
private static final String KAFKA_BROKER = "192.168.100.129:9092";
```

请修改为自己的 Kafka 地址：

Change it to your own Kafka broker address:

```java
private static final String KAFKA_BROKER = "your_kafka_ip:9092";
```

---

### 2. MySQL 数据库配置 | MySQL Configuration

需要在以下类中修改 MySQL 地址、数据库名、用户名和密码：

The MySQL URL, database name, username, and password should be updated in the following classes:

```text
FiveMinOrderDurationJob.java
PickupHotspotJob.java
OdFlowJob.java
PassengerStructureJob.java
LongDurationAlertJob.java
VendorEfficiencyJob.java
TaxiDashboardServer.java
```

示例配置：

Example configuration:

```java
private static final String MYSQL_URL =
        "jdbc:mysql://192.168.100.129:3306/taxi_realtime";

private static final String MYSQL_USER = "root";
private static final String MYSQL_PASSWORD = "123456";
```

请根据自己的 MySQL 环境修改：

Change them according to your own MySQL environment:

```java
private static final String MYSQL_URL =
        "jdbc:mysql://your_mysql_ip:3306/your_database_name";

private static final String MYSQL_USER = "your_mysql_user";
private static final String MYSQL_PASSWORD = "your_mysql_password";
```

---

### 3. CSV 文件路径配置 | CSV File Path Configuration

数据发送器位于：

The data producer is located in:

```text
TaxiCsvProducer.java
```

需要修改本地 CSV 文件路径：

Update the local CSV file path:

```java
private static final String CSV_PATH = "D:\\your_path\\train.csv";
```

Windows 路径中的反斜杠需要写成双反斜杠：

For Windows paths, backslashes should be written as double backslashes:

```java
private static final String CSV_PATH = "D:\\data\\train.csv";
```

---

### 4. Checkpoint 本地路径配置 | Local Checkpoint Path Configuration

每个 Flink Job 都配置了本地 Checkpoint 路径，例如：

Each Flink job has a local checkpoint directory, for example:

```java
private static final String LOCAL_CHECKPOINT_DIR = "C:\\flink-checkpoint\\taxi-ckp";
```

如果该路径不存在，程序会尝试自动创建；如果权限不足，请修改为自己电脑上可写的目录。

If the directory does not exist, the program will try to create it automatically. If permission is denied, please change it to a writable directory on your computer.

---

### 5. 前端 API 地址配置 | Frontend API Configuration

前端页面位于：

The frontend page is located in:

```text
src/main/resources/taxi-dashboard.html
```

如果后端 API 地址或端口发生变化，需要修改：

If the backend API address or port changes, update:

```javascript
const API = "http://localhost:8090";
```

---

## MySQL 结果表 | MySQL Result Tables

Flink 计算结果会写入以下 MySQL 表：

Flink writes computed results into the following MySQL tables:

```text
ads_5min_order_duration
ads_pickup_hotspot
ads_od_flow_top
ads_passenger_structure
ads_long_duration_alert
ads_vendor_efficiency
```

---

## 运行流程 | How to Run

### 1. 启动 Kafka 和 MySQL

### 1. Start Kafka and MySQL

请先启动 Kafka、MySQL 等基础服务。

Start Kafka and MySQL first.

---

### 2. 创建 Kafka Topic

### 2. Create Kafka Topic

```bash
bin/kafka-topics.sh --create \
--topic taxi_trip_source \
--bootstrap-server your_kafka_ip:9092
```

---

### 3. 创建 MySQL 数据库

### 3. Create MySQL Database

```sql
CREATE DATABASE IF NOT EXISTS taxi_realtime DEFAULT CHARACTER SET utf8mb4;
USE taxi_realtime;
```

然后创建 M-03 到 M-08 对应的结果表。

Then create the result tables for M-03 to M-08.

---

### 4. 运行 Flink 实时计算任务

### 4. Run Flink Jobs

依次运行以下 Job：

Run the following jobs one by one:

```text
FiveMinOrderDurationJob
PickupHotspotJob
OdFlowJob
PassengerStructureJob
LongDurationAlertJob
VendorEfficiencyJob
```

---

### 5. 运行 CSV 数据发送器

### 5. Run CSV Producer

```text
TaxiCsvProducer
```

该程序会读取本地 CSV 文件，并将出租车订单数据发送到 Kafka Topic。

This program reads the local CSV file and sends taxi trip records to the Kafka topic.

---

### 6. 启动 Java API 服务

### 6. Start Java API Server

运行：

Run:

```text
TaxiDashboardServer
```

启动成功后，可以访问：

After the server starts successfully, visit:

```text
http://localhost:8090/api/summary
```

---

### 7. 打开可视化大屏

### 7. Open Dashboard

打开以下文件：

Open the following file:

```text
src/main/resources/taxi-dashboard.html
```

---

## 常见问题 | Common Issues

### 1. 大屏没有数据 | Dashboard Shows No Data

请先检查 MySQL 结果表是否有数据：

Check whether MySQL result tables contain data:

```sql
SELECT COUNT(*) FROM ads_5min_order_duration;
SELECT COUNT(*) FROM ads_pickup_hotspot;
SELECT COUNT(*) FROM ads_od_flow_top;
SELECT COUNT(*) FROM ads_passenger_structure;
SELECT COUNT(*) FROM ads_long_duration_alert;
SELECT COUNT(*) FROM ads_vendor_efficiency;
```

如果表为空，请重新运行对应的 Flink Job 和 `TaxiCsvProducer`。

If the tables are empty, rerun the corresponding Flink job and `TaxiCsvProducer`.

---

### 2. MySQL 连接失败 | MySQL Connection Failed

请检查：

Please check:

```text
1. MySQL IP 是否正确 | Whether the MySQL IP is correct
2. 数据库名称是否正确 | Whether the database name is correct
3. 用户名和密码是否正确 | Whether the username and password are correct
4. MySQL 是否允许远程连接 | Whether MySQL allows remote connections
5. 3306 端口是否开放 | Whether port 3306 is open
```

---

### 3. Kafka 连接失败 | Kafka Connection Failed

请检查：

Please check:

```text
1. Kafka 是否启动 | Whether Kafka is running
2. Topic 是否创建 | Whether the topic has been created
3. bootstrap-server 地址是否正确 | Whether the bootstrap-server address is correct
4. 本机是否能访问虚拟机 Kafka 端口 | Whether the local machine can access the Kafka port in the virtual machine
```

---

### 4. Checkpoint 路径报错 | Checkpoint Path Error

如果出现 Checkpoint 目录无法创建，请修改本地 Checkpoint 路径：

If the checkpoint directory cannot be created, update the local checkpoint path:

```java
private static final String LOCAL_CHECKPOINT_DIR = "C:\\flink-checkpoint\\your-path";
```

---

## 注意事项 | Notes

1. 本项目主要用于课程实验和实时数据分析项目展示。
2. 本项目代码中包含本地运行配置，开发者运行前需要根据自己的环境修改相关参数。
3. This project is mainly for course experiments and real-time data analytics demonstration.
4. The code contains local runtime configurations. Developers should update related parameters according to their own environment before running the project.

---

## 作者 | Author

姓名：杜德浩
Name: Du Dehao


```
```
