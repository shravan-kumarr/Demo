# 🌩️ Spark ETL Pipeline on Azure  

## 📘 Overview  
This project showcases an **end-to-end ETL (Extract, Transform, Load)** workflow built using **Apache Spark**. The pipeline integrates, cleans, and enriches **hotel** and **weather** datasets stored in **Azure Blob Storage**, and deploys the Spark job to an **Azure Kubernetes Service (AKS)** cluster.  

The solution demonstrates a **cloud-native data engineering architecture** using **Terraform**, **Docker**, and **Spark-on-Kubernetes** for scalable, production-ready data processing.  

---

## ✨ Key Highlights  

- 🔹 Reads datasets from **Azure Blob Storage** (and optionally GCP).  
- 🔹 Cleanses hotel latitude/longitude values via **OpenCage Geocoding API**.  
- 🔹 Generates **4-character geohash** identifiers for spatial joins.  
- 🔹 Performs a **left join** between hotel and weather datasets based on the geohash.  
- 🔹 Outputs **partitioned Parquet files** to Azure storage for efficient analytics.  
- 🔹 Deploys on Kubernetes using **Terraform provisioning** and **Dockerized Spark images**.  
- 🔹 Includes configuration for optimized resource usage on **free-tier AKS clusters**.  

---

## 🗂️ Dataset Preparation  

### 1️⃣ Extracting Data  
The provided dataset is zipped. Use the following command to unzip it:  
```bash
unzip m06sparkbasics.zip -d /path/to/output
```

After extraction, the structure should look like this:  

```
m06sparkbasics/
├── hotels.csv
└── weather/
    ├── year=2017/
    │   ├── month=01/day=01/part-00000.parquet
    │   ├── month=02/day=01/part-00000.parquet
    └── year=2016/
        └── month=12/day=31/part-00000.parquet
```

---

## ☁️ Setting up Azure Environment  

### 2️⃣ Resource Creation  
We provision required Azure resources via CLI:  

```bash
# Create Resource Group
az group create --name sparketlgrp --location westeurope  

# Create Storage Account
az storage account create --name sparketlstorage --resource-group sparketlgrp --location westeurope --sku Standard_LRS  

# Create Container
az storage container create --name sparkcontainer --account-name sparketlstorage  
```

### 3️⃣ Uploading Data  
Upload your datasets (both `hotels.csv` and the `weather/` directory) to the created container.  



## ⚙️ Spark Job Execution  

### 🔹 Script 1: `hotel_geohash_generator.py`  
- Loads and cleans hotel data.  
- Uses OpenCage API to correct invalid coordinates.  
- Adds a geohash column for spatial operations.  



### 🔹 Script 2: `weather_hotel_join.py`  
- Reads weather parquet data.  
- Generates matching geohash keys.  
- Performs a **left join** with hotel data and writes results to Azure Blob.  


## 🐳 Building and Managing Docker Image  

### 4️⃣ Docker Steps  

#### Login to Docker
```bash
docker login
```

#### Build Docker Image  
```bash
docker build -t acrdevwesteurope.azurecr.io/spark-etl-job:latest -f docker/Dockerfile docker/
```

#### Tag & Push to ACR  
```bash
docker tag spark-etl-job:latest acrdevwesteurope.azurecr.io/spark-etl-job:latest  
docker push acrdevwesteurope.azurecr.io/spark-etl-job:latest  
```



## ☸️ Deploying to AKS  

### 5️⃣ Access Cluster and Registry  
```bash
az acr login --name acrdevwesteurope  
terraform output acr_login_server  
az aks get-credentials --resource-group sparketlgrp --name aks-etl-cluster  
kubectl get nodes  
```


### 6️⃣ Spark Job Submission on Kubernetes  
Run the following command to submit your Spark ETL job:  

```bash
spark-submit   --master k8s://https://<aks-api-server>:443   --deploy-mode cluster   --name spark-etl-job   --conf spark.kubernetes.container.image=acrdevwesteurope.azurecr.io/spark-etl-job:latest   --conf spark.kubernetes.namespace=default   --conf spark.kubernetes.authenticate.driver.serviceAccountName=spark   --conf spark.kubernetes.executor.instances=2   --conf spark.executor.memory=4g   --conf spark.driver.memory=4g   --py-files local:///opt/etl_job.zip   local:///opt/src/main/python/main_task.py
```


## 🪣 Output Validation  

Once completed, the enriched and joined dataset is written back to Azure Blob Storage in **Parquet format**, partitioned for performance.  
