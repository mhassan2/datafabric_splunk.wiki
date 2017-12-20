<div class="headline">![](img/logo.png)</div>

<div class="main">
![2.1 Docker Icon](img/2.1.1.png)
# Splunk Data Fabric Integration Sandbox Tutorial

## Table of Contents

*   [1\. Introduction](#1.)

1.  [1.1 Prerequisites](#1.1)
2.  [1.2 Outline](#1.2)
3.  [1.3 Note](#1.3)

*   [2\. Pre-Configuration Setup](#2.)

1.  [2.1 SSH into VM](#2.1)
2.  [2.2 How to Start / Stop Splunk](#2.2)

*   [3\. How to Process Data from Hadoop on Splunk](#3.)

1.  [3.1 Description](#3.1)
2.  [3.2 How to Start / Stop Hadoop](#3.2)
3.  [3.3 How to Load Data into HDFS](#3.3)
4.  [3.4 How to Configure Splunk Analytics for Hadoop](#3.4)
5.  [3.5 How to Run a Splunk Analytics for Hadoop Search and Validate Effective MapReduce Jobs](#3.5)
6.  [3.6 How to Examine the Change of File System Structure on HDFS](#3.6)
[](#3.6)

[](#3.6)
*   [](#3.6)[4\. Hadoop - Best Practice to Improve Performance](#4.)

1.  [4.1 Description](#4.1)
2.  [4.2 How to Extract Time from HDFS](#4.2)
3.  [4.3 How to Enable Report Acceleration](#4.3)
4.  [4.4 Examine the Runtime of Report Acceleration](#4.4)

*   [5\. Hadoop Data Roll - How to Archive Indexed Data from Splunk into HDFS](#5.)

1.  [5.1 Description](#5.1)
2.  [5.2 How to Load and Index Data into Splunk](#5.2)
3.  [5.3 How to Archive the indexed “splunkaccesscombine” Data into HDFS](#5.3)

*   [6\. How to Process Data from MySQL on Splunk](#6.)

1.  [6.1 Description](#6.1)
2.  [6.2 Sample MySQL database](#6.2)
3.  [6.3 How to Configure Splunk DB Connect for MySQL](#6.3)
4.  [6.4 How to Run dbxquery Command](#6.4)
5.  [6.5 How to Use DB Inputs](#6.5)
6.  [6.6 How to Use DB Lookup](#6.6)
[](#6.6)

[](#6.6)
*   [](#6.6)[7\. How to Process Data from Kafka on Splunk](#7.)

1.  [7.1 Description](#7.1)
2.  [7.2 Start, Configure and Populate Kafka Server](#7.2)
3.  [7.3 How to Use Splunk Add-on for Kafka](#7.3)
4.  [7.4 How to Use Splunk HEC with Kafka](#7.4)

*   [8\. How to Process Data from Nifi on Splunk](#8.)

1.  [8.1 Description](#8.1)
2.  [8.2 How to Configure Splunk for Nifi](#8.2)
3.  [8.3 Start Nifi UI](#8.3)
4.  [8.4 How to Configure Nifi Processors for Use Case – Manipulating Data before Consuming into Splunk](#8.4)
5.  [8.5 How to Validate input from Nifi](#8.5)
6.  [8.6 How to Configure Nifi Processors for Use Case – Extract Data from Splunk (REST API) to Populate Data into External Platforms](#8.6)
[](#8.6)
8.  [](#8.6)[8.7 How to Validate input from Nifi](#8.7)
[](#8.7)

[](#8.7)
*   [](#8.7)[9\. Overview](#9.)

1.  [9.1 Report Overview](#9.1)
2.  [9.2 Dashboard Overview](#9.2)

<a class="jump_target" name="1."></a>

## 1\. Introduction

In an effort to assist our customers to integrate Splunk with Hadoop, RDBMS, Kafka, Nifi and other software components, we developed Splunk Data Fabric Integration Sandbox virtual environment. The purpose of the Sandbox is to correlate the components that make up the Splunk data fabric embrace initiative process. The practitioners can now immediately try and experience the power of a Splunk integration with different external software components like Hadoop, RDBMS, Kafka and Nifi, with the ability to search, visualize and analyze the pre-populated data. There is no hassle of setting them up separately!

<a class="jump_target" name="1.1"></a>

### 1.1 Prerequisites

*   Downloaded and Installed Splunk Data Fabric Integration Sandbox.
*   Data Set Used: pre-loaded tutorial data sets.
*   In this tutorial, the sandbox is to be installed on Docker container virtual machine (VM) without GUI (graphical user interface), getting connected remotely using SSH.
*   The operating system of this VM is CentOS Linux 7.
*   The IP address of this VM is configured to be “127.0.0.1” and password required for all process in this tutorial is preset to be “splunk123” for root user.

<a class="jump_target" name="1.2"></a>

### 1.2 Outline

*   Pre-Configuration
*   Process data from Hadoop on Splunk
*   Process data from RDBMS on Splunk
*   Process data from Kafka on Splunk
*   Process data from Nifi on Splunk

<a class="jump_target" name="1.3"></a>

### 1.3 Note

All the sample data **have been loaded** into the VM in this tutorial according to the following tutorial steps. For practice or customization purpose, you are welcome to follow the steps and **change the variables** accordingly with your own data sets.

<a class="jump_target" name="2."></a>

## 2\. Pre-Configuration Setup

<a class="jump_target" name="2.1"></a>

### 2.1 SSH into VM

**Step 1:** Download and Install [Docker](https://store.docker.com/) on your host operating system

*   Select the Docker Image
![2.1 Docker Icon](img/2.1.1.png)

*   Click Docker --> Preferences --> Advanced to modify the CPU and Memory used by the container as below:
![2.1 Docker Advanced Settings](img/2.1.2.png)

**Step 2:** Download and Install Splunk Data Fabric Integration Sandbox

*   Open a terminal on your **host machine**, To download the image and run the container type the below command (~10 minutes to download and run):

<div class="command">**docker run -d --name=DF01 --hostname=DF01 -p 2122:22 -p 8000:8000 -p 8088:8088 -p 9090:9090 -p 50070:50070 -p 8042:8042 -p 19888:19888 -e NIFI="NO" -e KAFKA="NO" -e ZK="NO" splunknbox/splunk_datafabric**</div>

*   That process takes around 10 minutes and you should see "Status: Downloaded newer image for splunknbox/splunk_datafabric:latest" once you are done
*   Explanation of the docker run command:

    <div class="command">Splunk port: **8000**</div>

    <div class="command">Hadoop Yarn port: **8088**</div>

    <div class="command">Hadoop HDFS port: **50070**</div>

    <div class="command">Nifi port: **9090**</div>

    <div class="command">To prevent a service from staring set the var to "NO": **-e NIFI="NO" -e KAFKA="NO" -e ZK="NO"**</div>

*   open a terminal and SSH into the VM:

<div class="command">**$ ssh root@127.0.0.1 -p 2122**</div>

<div class="command">**password: (enter splunk123)**</div>

*   Or Open a terminal on your host machine, Log into the VM:

    <div class="command">**docker exec -ti DF01 /bin/bash**</div>

*   common docker commands:

    <div class="command">stop container: **docker stop DF01**</div>

    <div class="command">start container: **docker start DF01**</div>

    <div class="command">delete container: **docker rm -f DF01**</div>

    <div class="command">see all images: **docker images**</div>

    <div class="command">delete image: **docker rmi splunknbox/splunk_datafabric**</div>

    <div class="command">see all containers: **docker ps –a**</div>

<a class="jump_target" name="2.2"></a>

### 2.2 How to Start / Stop Splunk

*   Start Splunk
**Option 1:**

<div class="command">[root@localhost ~]# /opt/splunk/bin/splunk start</div>

**Option 2:**

<div class="command">[root@localhost bin]# cd /opt/splunk/bin</div>

<div class="command">[root@localhost bin]# ./splunk start</div>

*   Check Splunk Status

<div class="command">[root@localhost bin]# ./splunk status</div>

*   Stop Splunk

<div class="command">[root@localhost bin]# ./splunk stop</div>

*   Browse Splunk Web interface: [http://localhost:8000/](http://localhost:8000/)

<div class="command">Username: admin</div>

<div class="command">Password: splunk123</div>

**Note:** Even though it says “The Splunk web interface is at http://DF01:8000” after you start Splunkd, that IP address is for accessing Splunk Web inside the VM. To access Splunk Web on host machine browser, please use [http://localhost:8000/](http://localhost:8000/).

<a class="jump_target" name="3."></a>

## 3\. How to Process Data from Hadoop on Splunk

<a class="jump_target" name="3.1"></a>

### 3.1 Description

This section will enable you to configure Splunk Analytics for Hadoop with Yarn. At the end of this section, you should be able to create a report running MapReduce Job.

<a class="jump_target" name="3.2"></a>

### 3.2 How to start / stop Hadoop

**Hadoop Distributed File System**

*   Start NameNode daemon and DataNode daemon

    <div class="command">[root@localhost bin]# cd /opt/hadoop-2.9.0</div>

    <div class="command">[root@localhost hadoop-2.9.0]# sbin/start-dfs.sh</div>

*   Stop NameNode daemon and DataNode daemon

    <div class="command">[root@localhost hadoop-2.9.0]# sbin/stop-dfs.sh</div>

*   Browse the web interface for the NameNode: [http://localhost:50070/](http://localhost:50070/)

**YARN**

*   Start ResourceManager daemon and NodeManager daemon

    <div class="command">[root@localhost hadoop-2.9.0]# sbin/start-yarn.sh</div>

*   Stop ResourceManager daemon and NodeManager daemon

    <div class="command">[root@localhost hadoop-2.9.0]# sbin/stop-yarn.sh</div>

*   Browse the web interface for the ResourceManager: [http://localhost:8088/cluster](http://localhost:8088/cluster)

<a class="jump_target" name="3.3"></a>

### 3.3 How to Load Data into HDFS

**Note:** As mention in Section 1.3, the data in this tutorial have been loaded in HDFS already, which means the following steps have been implemented. You can change the variables accordingly with your own data sets to follow the steps.

**Step 1:** Copy the Data (Hunkdata.json.gz) into the VM

*   Open another terminal on your host machine, change directory to the folder where you store your sample data, then run the following command:

    <div class="command">$ scp Hunkdata.json.gz root@localhost:/opt</div>

**Step 2:** Put the data set into HDFS using the -put command:

*   [root@localhost hadoop-2.9.0]# bin/hdfs dfs -put /opt/Hunkdata.json.gz /user/root/data

**Note:** hdfs dfs <args> is a synonym for Hadoop fs <args> if HDFS is being used. For more Hadoop File System (FS) shell commands, please refer to:
[https://hadoop.apache.org/docs/r2.9.0/hadoop-project-dist/hadoop-common/FileSystemShell.html#ls](https://hadoop.apache.org/docs/r2.9.0/hadoop-project-dist/hadoop-common/FileSystemShell.html#ls)

**Step 3:** Confirm the data in the file system

*   **Option 1** -Use Terminal

    <div class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -ls /user/root/data</div>

    ![3.3 Hadoop File Structure](img/3.3.1.png)
*   **Option 2** -Use NameNode Web Interface

    <div>[http://localhost:50070/](http://localhost:50070/) --> Utilities (drop-down menu) --> Browse the file system --> user --> root --> data --> Hunkdata.json.gz</div>

**Extra Step:**

*   If you encounter errors like “Cannot delete xxx (file) Name node is in safe mode.” when trying to remove directory or file, please run the following command to turn off safe mode.
*   open a terminal and SSH into the VM:

<div class="command">**$ ssh root@127.0.0.1 -p 2122**</div>

<div class="command">**password: (enter splunk123)**</div>

<div class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfsadmin -safemode leave</div>

<a class="jump_target" name="3.4"></a>

### 3.4 How to Configure Splunk Analytics for Hadoop

**Step 1:** Collect the setting output of the following variables

*   Java Home

    <div class="command">[root@localhost]# which java</div>

    <div>Output: /usr/bin/java</div>

*   Hadoop Home

    <div>Output: /opt/hadoop-2.9.0</div>

*   Hadoop Version

    <div>Output: Hadoop 2.9.0 (Yarn)</div>

*   NameNode Port Value (File System)

    <div>Browse to ResourceManager Conf file [http://localhost:8088/conf](http://localhost:8088/conf) and look for the value of “fs.defaultFS”

    <div>Output: hdfs://localhost:8020</div>

    </div>

*   Yarn Resource Manager Address

    <div>Browse to ResourceManager Conf file [http://localhost:8088/conf](http://localhost:8088/conf) and look for the value of “yarn.resourcemanager.address”</div>

    <div>Output: DF01:8032</div>

*   Yarn Resource Manager Scheduler Address

    <div>Browse to ResourceManager Conf file [http://localhost:8088/conf](http://localhost:8088/conf) and look for the value of “yarn.resourcemanager.scheduler.address”</div>

    <div>Output: DF01:8030</div>

**Step 2:** Configure Splunk Provider for Hadoop

*   Start Splunk (refer to Section 2.2) --> Browse to Splunk Web ([http://localhost:8000/](http://localhost:8000/)) --> Settings --> Virtual indexes --> Providers --> New Provider
*   Then we can configure it based on the above setting output we have collected. We will assign path value “/user/root/splunkmr” to HDFS Working Directory as Hadoop’s workspace. ![3.4 Splunk Provider for Hadoop Settings](img/3.4.1.png)

    **Note:** For better performance, please change the value of “vix.env.HADOOP_HEAPSIZE” from 512 to 1024 under “Additional Settings”.

    ![3.4 Splunk Provider for Hadoop Settings](img/3.4.2.png)
*   Then save.

**Step 3:** Configure Splunk Virtual Index for Hadoop

*   Start Splunk (refer to Section 2.2) --> Browse to Splunk Web ([http://localhost:8000/](http://localhost:8000/)) --> Settings --> Virtual indexes --> Virtual Indexes --> New Virtual Index
*   Create a new Virtual Index called “orders”. Point the new Virtual Index to our sample data file (Hunkdata.json.gz) which is under “/user/root/data”.
![3.4 Splunk Virtual Index for Hadoop](img/3.4.3.png)

<a class="jump_target" name="3.5"></a>

### 3.5 How to Run a Splunk Analytics for Hadoop Search and Validate Effective MapReduce Jobs

**Step 1:** Run a Splunk Analytics for Hadoop Search

*   Enter “index = orders” and choose “All time” in the time range picker, then click Search. We will be able to see all the field/value pairs.

**Step 2:** Run a Search requiring MapReduce Job

*   To validate that we are running MapReduce jobs we need to meet the following two requirements:
    1.  A search including Splunk Transforming Commands, such as “stats” or “top”, etc.
    2.  Under “smart mode”

    <div>Run a MapReduce Job:

    1.  index=orders| top limit=10 "customer.city"
    2.  Visualization: Pie Chart

    </div>

    <div>Save As Report:

    1.  Title: Top 10 Customer City - Hadoop
    2.  Permissions: All Apps

    </div>

**Error Workaround** If you encounter the following error **Name Node is in Safe Mode**:

![3.5 Possible Error when Running MapReduce Job](img/3.5.1.png)

*   Please run the following command to turn off safe mode.
*   open a terminal and SSH into the VM:

<div class="command">**$ ssh root@127.0.0.1 -p 2122**</div>

<div class="command">**password: (enter splunk123)**</div>

<div class="command">**[root@localhost hadoop-2.9.0]# bin/hdfs dfsadmin -safemode leave**</div>

*   Re-run the Splunk search

**Step 3:** Validate Effective MapReduce Jobs (or debug other issues)

*   Option 1: On Splunk Web, look for a green check mark in front of the total number of events under the search bar
![3.5 MapReduce Job Validation on Splunk Web](img/3.5.2.png)

*   Option 2: On Splunk Web, Job (drop-down menu) Inspect Job search.log look for “job.name=SPLK_”
*   Option 3: On ResourceManager Web ([http://localhost:8088/cluster](http://localhost:8088/cluster)), Cluster --> FINISHED --> job starts with “SPLK_” --> FinalStatus --> SUCCEEDED

<a class="jump_target" name="3.6"></a>

### 3.6 How to Examine the Change of File System Structure on HDFS

**Step 1:** Look under HDFS Working Directory to see what folders it contains

*   Under hadoop_provider, the flag “HDFS Working Directory” is set to path value “/user/root/splunkmr” as Hadoop’s workspace, thus we can look under this newly created directory through the following command:

<div class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -ls /user/root/splunkmr</div>

![3.6 HDFS Working Directory](img/3.6.1.png)

<div>dispatch = location of temp results from MR Jobs</div>

<div>packages = location of SplunkD (will be sent to data nodes)</div>

<div>bundles = location of configurations (will be sent to data nodes)</div>

**Step 2:** Look under Datanode

*   [root@localhost hadoop-2.9.0]# bin/hdfs dfs -ls /tmp
![3.6 Datanode File Structure](img/3.6.2.png)

<div>/tmp/splunk is the location of Splunkd on each datanode</div>

<div>Flag = vix.splunk.home.datanode</div>

**Error Workaround:** if you encounter other types of Errors while running MapReduce jobs, please try the following steps **IN ORDER** for potential fix:

*   [root@localhost hadoop-2.9.0]# sbin/stop-yarn.sh
*   [root@localhost hadoop-2.9.0]# sbin/stop-dfs.sh
*   [root@localhost hadoop-2.9.0]# sbin/start-dfs.sh
*   [root@localhost hadoop-2.9.0]# sbin/start.yarn.sh

**Note:** Please DO NOT POWER OFF the VM without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the VM (please refer to the following 2 commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data.

*   [root@localhost hadoop-2.9.0]# sbin/stop-yarn.sh
*   [root@localhost hadoop-2.9.0]# sbin/stop-dfs.sh

<a class="jump_target" name="4."></a>

## 4\. Hadoop – Best Practice to Improve Performance

<a class="jump_target" name="4.1"></a>

### 4.1 Description

This section will enable you to measure the performance improvement you gain with Report Acceleration and with extracting time from HDFS. The goal of the date-time extraction before searching is to improve performance by narrowing down the size of data being searched and analyzed.

<a class="jump_target" name="4.2"></a>

### 4.2 How to Extract Time from HDFS

**Step 1:** Create HDFS Structure with date structure and upload Avro files

We first put two Avro files in HDFS under path: /user/root/data/avro after the following steps:

*   [root@localhost hadoop-2.9.0]# bin/hdfs dfs -mkdir /user/root/data/avro
*   [root@localhost hadoop-2.9.0]# bin/hdfs dfs -mkdir /user/root/data/avro/20170731
*   [root@localhost hadoop-2.9.0]# bin hdfs dfs -mkdir /user/root/data/avro/20170801

After the above steps, the final directory will be like this (run the following command):

*   [root@localhost hadoop-2.9.0]# bin/hdfs dfs -ls -R /user/root/data/avro
![4.2 HDFS File Directory](img/4.2.1.png)

**Step 2:** Create Virtual Index and configure date extraction

Splunk Web --> Settings --> Virtual indexes --> Virtual Indexes --> New Virtual Index --> Change the following settings:

<div>Name: avrodata</div>

<div>Provider: hadoop_provider</div>

*   Path

    <div>Path to data in HDFS: /user/root/data/avro</div>

    <div>Recursively process the directory: checked</div>

    <div>Whitelist: \.avro$</div>

    <div>Customized timestamp format: checked</div>

*   Time

    <div>Time capturing regex: .*?/avro/(\d+)/.*</div>

    <div>Time Format: yyyyMMdd</div>

    <div>Time Adjustment: 0 second(s)</div>

    <div>Time Range: 1 day(s)</div>

*   Save
![New Virtual Index Settings](img/4.2.2.png)

**Step 3:** Validate Performance Improvement

*   Run Search: index=avrodata | top limit=20 ip
           Time range picker: All time

    <div>Job --> Inspect Job --> Note down runtime</div>

    <div>This search has completed and has returned 20 results by scanning 8,649 events in xx seconds</div>

*   Run Search: index=avrodata | top limit=20 ip
           Time range picker: Since 8/1/17

    <div>Job --> Inspect Job --> Note down runtime</div>

    <div>This search has completed and has returned 20 results by scanning 4,319 events in xx seconds</div>

    **Note:** The second search should run faster and scan fewer events from HDFS.

<a class="jump_target" name="4.3"></a>

### 4.3 How to Enable Report Acceleration

**Step 1:** Run and Inspect a Search

*   Run Search: index=orders | stats avg(items{}.price) by items{}.category
           Time range picker: All time
*   Inspect Job: Job (drop-down menu) --> Inspect Job --> Note down runtime
    This search has completed and has returned 5 results by scanning 684,086 events in 84.194 seconds

**Step 2:** Enable Acceleration

*   Save As --> Report --> Average Price by Category --> Acceleration
    Accelerate Report: Check
    Summary Range: All Time
![4.3 Report Acceleration](img/4.3.1.png)

**Step 3:** Initial Inspection

*   Splunk Web --> Reports --> Average Price by Category --> Open in Search --> Job --> Inspect Job --> Note down runtime
    This search has completed and has returned 5 results by scanning 684,086 events in **60.665** seconds
    **Note:** At this moment, the report is not accelerated yet. Please just wait for 5 minutes.

**Step 4:** Re-inspection

*   Splunk Web --> Reports --> Average Price by Category --> Open in Search --> Job --> Inspect Job --> Note down runtime
    This search has completed and has returned 5 results by scanning 684,086 events in **5.735** seconds
    **Note:** This time, the report should be returned within few seconds.

<a class="jump_target" name="4.4"></a>

### 4.4 Examine the Runtime of Report Acceleration

*   Job Inspector
    Job --> Inspect Job --> Check to see whether output comes from erp.hadoop_provider.cache.bytes
![4.4 Report Acceleration Job Inspector](img/4.4.1.png)

*   Splunk Web --> Settings --> Report Acceleration Summaries --> (click) Summary ID
![4.4 Report Acceleration Summaries](img/4.4.2.png)

*   Navigate to the HDFS Path “/user/root/splunkmr/cache” to examine the file Splunk created and is storing under this directory using command:

<div class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -ls /user/root/splunkmr/cache</div>

![4.4 Report Acceleration HDFS Path](img/4.4.3.png)

*   ResourceManager Web ([http://localhost:8088/cluster](http://localhost:8088/cluster)) --> Cluster --> FINISHED
    Look for jobs started with “SPLK_”, which are based on our first two searches. However, any additional search based on Report Acceleration SHOULD NOT generate any NEW jobs.

**Note:** Please DO NOT POWER OFF the VM without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the VM (please refer to the following 2 commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data.

*   [root@localhost hadoop-2.9.0]# sbin/stop-yarn.sh
*   [root@localhost hadoop-2.9.0]# sbin/stop-dfs.sh

<a class="jump_target" name="5."></a>

## 5\. Hadoop Data Roll – How to Archive Indexed Data from Splunk into HDFS

<a class="jump_target" name="5.1"></a>

### 5.1 Description

This section will enable you to archive indexed data from Splunk to HDFS to meet your data retention policies without using valuable indexer space. Meanwhile, the archived data will still be searchable and this section will also show you how to search the archived data.

<a class="jump_target" name="5.2"></a>

### 5.2 How to Load and Index Data into Splunk

**Step 1:** Copy the Data (accesscombined.json) into the VM

*   Open another terminal on your host machine, change directory to the folder where you store your sample data, then run the following command:

<div class="command">$ scp accesscombined.json root@localhost:/opt</div>

**Step 2:** Create a New Splunk Index

*   Settings --> Indexes --> New Index --> Change the following settings:
    Index Name:splunkaccesscombine
    Max Size of Entire Index: 500 MB

**Step 3:** Index the Raw Data

*   Settings --> Data Inputs --> Files & directories --> New --> Change the following settings:

    **Select Source**
    File or Directory: /opt/accesscombined.json
    Switch to: Index Once

    **Input Settings** Index: splunkaccesscombine

    Review should look like:
    ![5.2 Splunkaccesscombine Input Review](img/5.2.1.png)

**Step 4:** Examine the Indexer

*   Settings --> Indexes --> splunkaccesscombine
*   Run search: index=splunkaccesscombine, time range picker “All time”
*   Run search: index=splunkaccesscombine | top limit=5 "result.status_type", time range picker “All time”
*   Select Visualization: Column Chart
*   Save As Report: Top 5 Status Type - Splunk
            Permissions: All Apps

<a class="jump_target" name="5.3"></a>

### 5.3 How to Archive the indexed “splunkaccesscombine” Data into HDFS

**Step 1:**

*   Settings --> Virtual Indexes --> Archived Indexes --> New Archived Indexes --> Change the following settings
    Splunk Index(es): splunkaccesscombine
    Archived Index Name Suffix: _archive
    Destination Provider: Hadoop_provider
    Destination Path in HDFS: /user/root/archive/
    Order Than: 1 hour(s)
    **DO NOT** check “Enable Unified Search”
    ![5.3 Archived Index Setting](img/5.3.1.png)

**Step 2:**

*   Settings --> Virtual Indexes --> Archived Indexes --> Max Bandwidth (Provider) --> Get Redirected to Providers Setting Interface --> Change the following settings under Archiving Settings

    Tick: Enable Archive Bandwidth Throtting
    Max Archiving Bandwidth: 1 Mbit/s
    ![5.3 Archiving Settings](img/5.3.2.png)

**Step 3:** Manually Trigger the Archiving Process

**Note:** Archiving indexed data from Splunk to HDFS requires the bucket to be in Warm or Cold state. Therefore, we can either wait for one day, or restart Splunk.

*   Restart Splunk to force the buckets to change from Hot to Warm: Settings --> Sever Control --> Restart Splunk
*   Run archivingbuckets manually in the search bar: | archivebuckets forcerun=1

**Note:** Every 60 minutes, the Splunk Archiver App on each indexer should execute the search “= | archivebuckets”. The “| archivebuckets forcerun=1” command will manually trigger bucket copying from the indexer to HDFS, similar to the following command:

<div class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -put bucket /user/root/archive</div>

*   Wait until you see the Green Checkmark under the search bar. It might take a few minutes.
![5.3 Manually Trigger the Archiving Process](img/5.3.3.png)

**Step 4:** Examine the Archived Data

*   Splunk archiver Overview: Settings --> Virtual Indexes --> Archived Indexes --> View Dashboards
    This option directs you to the Splunk Archiver App interface to examine the archiving process.
![5.3 Splunk Archiver Overview](img/5.3.4.png)

*   Hadoop File System Overview: [http://localhost:50070](http://localhost:50070) --> Utilities (drop-down menu) --> Browse the file system --> user --> root --> archive --> splunkaccesscombine_archive --> archive_v3 --> splunkaccesscombine --> 5C8557B3-E95C-4FA2-8817-3EF29196C006 --> 1434931200_1433548800 --> 1434240000_1433548800 --> db_1433926501_1433810160_0 --> journal.gz
![5.3 Hadoop File System Overview](img/5.3.5.png)

**Step 5:** Verify the Archived Data are Searchable

*   Run search: index=splunkaccesscombine_archive| top limit=5 "result.status_type"
          Time range picker: All time
          Visualization: Column Chart
*   Save As Report: Top 5 Status Type Archive – Hadoop Data Roll
            Permissions: All Apps
*   ResourceManager Web ([http://localhost:8088/cluster](http://localhost:8088/cluster)) --> Cluster --> FINISHED --> job starts with “SPLK_” --> FinalStatus --> SUCCEEDED

**Note:** Please DO NOT POWER OFF the VM without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the VM (please refer to the following 2 commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data.

*   [root@localhost hadoop-2.9.0]# sbin/stop-yarn.sh
*   [root@localhost hadoop-2.9.0]# sbin/stop-dfs.sh

<a class="jump_target" name="6."></a>

## 6\. How to Process Data from MySQL on Splunk

<a class="jump_target" name="6.1"></a>

### 6.1 Description

This section will enable you to Query MySQL database using Splunk DB Connect. We will configure SQL Explorer (dbxquery), DB Inputs, DB Lookups. In the meanwhile, we should also be able to create a report using data from remote database.

*   **Note:** For working with databases from Splunk, it requires Splunk DB Connect App to help integrate structured data source with Splunk real-time machine data collection. After you’ve downloaded and installed Splunk DB Connect, the first step in the DB Connect setup process is installing a Java Database Connectivity (JDBC) database driver. In this section, we have pre-installed and pre-configured both Splunk DB Connect App and MySQL JDBC driver.
*   You can view the settings using CLI under the following path:

    <div class="command">[root@localhost /]# cd /opt/splunk/etc/apps/splunk_app_db_connect/local</div>

    <div class="command">[root@localhost /]# cd /opt/splunk/etc/apps/splunk_app_db_connect/drivers</div>

*   For instructions of deploying and using Splunk DB Connect, please refer to the following link:
    [http://docs.splunk.com/Documentation/DBX/3.1.0/DeployDBX/Checklist](http://docs.splunk.com/Documentation/DBX/3.1.0/DeployDBX/Checklist)
*   For instructions of installing database drivers, please refer to the following link:
    [http://docs.splunk.com/Documentation/DBX/latest/DeployDBX/Installdatabasedrivers](http://docs.splunk.com/Documentation/DBX/latest/DeployDBX/Installdatabasedrivers)

<a class="jump_target" name="6.2"></a>

### 6.2 Sample MySQL database

*   The sample MySQL database (world database) comes from the following link:
    [https://dev.mysql.com/doc/index-other.html](https://dev.mysql.com/doc/index-other.html)
*   We have imported the above sample data into MySQL instance on the VM. For instruction of loading data into MySQL, please refer to the following link:
    [https://dev.mysql.com/doc/world-setup/en/world-setup-installation.html](https://dev.mysql.com/doc/world-setup/en/world-setup-installation.html)
*   The World Database Schema is as follows:
![6.2 The World Database Schema](img/6.2.1.png)

*   To get familiar with the Sample Data, please run the following commands after SSH into VM:

    <div class="command">[root@localhost opt]# systemctl start mysql</div>

    <div class="command">[root@localhost opt]# mysql -u root -p</div>

    <div class="command">Enter password: splunk123</div>

    <div class="command">mysql> show databases;</div>

    <div class="command">mysql> use world;</div>

    <div class="command">mysql> show tables;</div>

    <div class="command">mysql> select * from city;</div>

    <div class="command">mysql> exit;</div>

*   **Note:**

    <div>To **stop** MySQL server, run</div>

    <div class="command">[root@localhost opt]# systemctl stop mysql</div>

    <div>To check the **status** of MySQL server, run</div>

    <div class="command">[root@localhost opt]# systemctl status mysql</div>

<a class="jump_target" name="6.3"></a>

### 6.3 How to Configure Splunk DB Connect for MySQL

*   Make sure MySQL is running by this command:

    <div class="command">[root@localhost opt]# systemctl start mysql</div>

**Step 1:** General Settings

*   Splunk Web --> Splunk DB Connect --> Configuration --> Settings --> General
    JRE Installation Path(JAVA_HOME): /usr/lib/jvm/java-8-oracle

**Step 2:** Drivers Settings

*   Splunk Web --> Splunk DB Connect --> Configuration --> Settings --> Drivers
    Make sure MySQL driver is Installed (with green check mark).

**Step 3:** Databases Identities

*   Splunk Web --> Splunk DB Connect --> Configuration --> Databases --> Identities --> New Identity

    Identity Name: mysql_user
    Username: root (your MySQL username)
    Password: splunk123 (your MySQL password)
    ![6.3 Database Identity Settings](img/6.3.1.png)

**Step 4:** Databases Connections

*   Splunk Web --> Splunk DB Connect --> Configuration --> Databases --> Connections --> New Connection

    **Settings**
    Connection Name: mysql_local
    Identity: mysql_user
    Connection Type: MySQL
    Host: localhost
    Port: 3306
    Default Database: world

    **Permissions**
    Application: Splunk DB Connect
    Sharing: Global

    <div>**Save**</div>

    ![6.3 Database Connection Settings](img/6.3.2.png)

<a class="jump_target" name="6.4"></a>

### 6.4 How to Run dbxquery Command

Splunk DB Connect provides the dbxquery command for executing SQL statements and stored procedures within Splunk Enterprise searches and dashboards. You can use SQL explorer to edit your query or write the dbxquery based on the syntax below.

**Step 1:** Create dbxquery

*   Splunk Web --> Splunk DB Connect --> Data Lab --> SQL Explorer

    Connection: mysql_local
    Catalog: world
    Table: countrylanguage
    Click “Open in Search”
    ![6.4 Dbxquery](img/6.4.1.png)

**Step 2:** Process Data Further

*   To demo data processing further, we can calculate popular languages in the world by the following search command:
    | dbxquery query="SELECT * FROM `world`.`countrylanguage`" connection="mysql_local"
    | top Language

*   Save As Report: World Popular Languages - MySQL
            Permissions: All Apps

<a class="jump_target" name="6.5"></a>

### 6.5 How to Use DB Inputs

**Step 1:** Create a New Splunk Index

*   Settings --> Indexes --> New Index --> Change the following settings:
    Index Name: mysqldata
    Max Size of Entire Index: 500 MB

**Step 2:** Configure DB Inputs

*   Splunk Web --> Splunk DB Connect --> Data Lab --> Inputs --> New Input

    **Set SQL Query**
    Connection: mysql_local
    Catalog: world
    SQL Editor: SELECT * FROM `world`.`city` WHERE ID > ? ORDER BY ID ASC
    Input Type: Rising
    Rising Column: ID
    Checkpoint Value: 0
    Timestamp: Current Index Time
    Click: Execute SQL (make sure you can preview data before you move to next step)
    ![6.5 SQL Query Settings](img/6.5.1.png)
    **Set Porperties**
    Name: mysql_cities
    Application: Search & Reporting
    Max Row to Retrieve: 10000
    Fetch Size: <blank>
    Execution Frequency: 3600
    Source Type: mysql
    Index: mysqldata

    **Finish**

**Step 3: Validate DB Inputs**

*   Run Search: index=mysqldata
    You should be able to see the event data from city table.
    ![6.5 Validate DB Inputs](img/6.5.2.png)

**Extra Step for Debugging**

*   If you cannot find any event results from the above search, go to:
    Splunk Web --> Splunk DB Connect --> Health --> DB Connect Input Health
*   If you see FAILED inputs, here is a potential fix:
    Splunk Web --> Settings --> Data inputs --> HTTP Event Collector --> Global Settings (top right corner) --> HTTP Port Number: 9088
*   Since Splunk HTTP Event Collector (HEC) default port 8088 is being used by Hadoop ResourceManager, we need to assign another port for HEC.

<a class="jump_target" name="6.6"></a>

### 6.6 How to Use DB Lookup

**Step 1:** Populate the “summary” index

*   Run Search: | dbxquery query="SELECT * FROM `world`.`city` " connection="mysql_local" | table ID | collect
    **Note:** The collect command adds the results of a search to a summary index that you specify. You must create the summary index before you invoke the collect command.

**Step 2:** View the current fields under summary index

*   Run Search: index=summary
    **Note:** Currently, there is only “ID” field from the original world table, “CountryCode”, “Name” and “Population” fields are not included. ![](img/6.6.1.png)

**Step 3:** Create Lookup

*   Splunk Web --> Splunk DB Connect --> Data Lab --> Lookups --> New Lookup

    **Set Reference Search**
    Index=summary

    **Set Lookup SQL**
    Connection: mysql_local
    Catalog: world
    Table: city

    **Field Mapping**
    Search Fields Mapping: ID (Match) ID
    Lookup Fields: Population (AS) City_Population
            CountryCode (AS) Country_Code
            Name (AS) City_Name
    ![](img/6.6.2.png)

    **Set Properties**
    Name: MySQL_city_lookup
    Application: Search & Reporting

    **Finish/Complete**
    You can see the generated dbxlookup command under Summary now
    ![](img/6.6.3.png)

**Step 4:** Enrich the indexed events under summary Index by running lookup against remote database

*   Run Search: index="summary" | dbxlookup lookup=MySQL_city_lookup | table ID Country_Code City_Name City_Population | sort - City_Population
           Time range picker: All time

*   Validate the enriched table:
    ![](img/6.6.4.png)
*   Save As Report: World City Population DB Lookup - MySQL
            Permissions: All Apps

<a class="jump_target" name="7."></a>

## 7\. How to Process Data from Kafka on Splunk

<a class="jump_target" name="7.1"></a>

### 7.1 Description

This lab will enable you to consume messages from Kafka into a Splunk Indexer and you should be able to create a report based on Kafka data.

<a class="jump_target" name="7.2"></a>

### 7.2 Start, Configure and Populate Kafka Server

**Note:** If you pre-started ZooKeeper and Kafka, you can skip right into Creating a Topic or Populating an existing Topic sections

**Step 1:** Start ZooKeeper Server

*   Kafka uses Zookeeper so you need to first start a Zookeeper server if you don’t already have one. You can use the convenience script packaged with kafka to get a quick-and-dirty single-node ZooKeeper instance.

    <div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/zookeeper-server-start.sh config/zookeeper.properties</div>

**Step 2:** Start Kafka Server

*   Open ANOTHER Terminal/Shell and SSH into VM

    <div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-server-start.sh config/server.properties</div>

**Step 3:** Create a Topic

*   Open ANOTHER Terminal/Shell and SSH into VM

    <div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic splunkkafka</div>

    <div>To view the topics that we have created, we can run the list topic command:</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --list --zookeeper localhost:2181</div>

**Step 4:** Send Some Messages

*   Kafka comes with a command line client that will take input from a file or from standard input and send it out as messages to the Kafka cluster. By default, each line will be sent as a separate message.
*   Open ANOTHER Terminal/Shell and SSH into VM

    <div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-console-producer.sh --broker-list localhost:9092 --topic splunkkafka</div>

    <div class="command">> This is splunkkafka message 1</div>

    <div class="command">> This is splunkkafka message 2</div>

**Step 5:** Start a Consumer

*   Kafka also has a command line consumer that will dump out messages to standard output.
*   Open ANOTHER Terminal/Shell and SSH into VM

    <div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic splunkkafka --from-beginning</div>

    <div class="command">This is splunkkafka message 1</div>

    <div class="command">This is splunkkafka message 2</div>

*   **Note:** If you have each of the above commands running in a different terminal then you should now be able to type messages into the producer terminal and see them appear in the consumer terminal. The final layout should be similar to:
    ![7.2 Final Layout of Terminals](img/7.2.1.png)

<a class="jump_target" name="7.3"></a>

### 7.3 How to Use Splunk Add-on for Kafka

**Step 1:** Download and Install Splunk Add-on for Kafka

*   In this VM, we have downloaded and installed this add-on, you can download the add-on from [here](https://splunkbase.splunk.com/app/2935/).
*   To install it: Open another terminal on your host machine, change directory to the folder where you store your .tgz file, then run the following command:

    <div class="command">$ scp splunk-add-on-for-kafka_110.tgz@localhost:/opt/splunk/etc/apps</div>

    <div class="command">[root@localhost apps]# tar -xvzf splunk-add-on-for-kafka_110.tgz</div>

**Step 2:** Create a New Index

*   Splunk Web --> Indexes --> New Index --> Change the following settings:
    Index Name: kafkadata
    Max Size of Entire Index: 500 MB

**Step 3:** Configure the Add-on

*   Splunk Web --> Apps (Manage Apps) --> Splunk Add-on Kafka --> Set up

    **Add Kafka Cluster**
    Kafka Cluster: FavoriteKafkaCluster
    Kafka Brokers: localhost:9092
    Topic Whitelist: splunkkafka
    Partition Offset: Earliest
    Index: kafkadata
    Save
    ![7.3 Kafka Cluster Settings](img/7.3.1.png)
    **Add Forwarder**
    Forwarder Name: LocalHF
    Heavy Forwarder hostname and Port: localhost:8089
    Heavy Forwarder Username: admin
    Heavy Forwarder Password: splunk123
    Save
    ![7.3 Forwarder Settings](img/7.3.2.png)
    **Save**
    ![7.3 Overview of Splunk Add-on Kafka Settings](img/7.3.3.png)
*   You can also view these settings using CLI under the following path:

    <div class="command">[root@localhost local]# cd /opt/splunk/etc/apps/Splunk_TA_kafka/local</div>

    <div class="command">[root@localhost local]# vi kafka_credentials.conf</div>

    <div class="command">[root@localhost local]# vi kafka_forwarder_credentials.conf</div>

*   For more information regarding the configuration, please refer to:
    [http://docs.splunk.com/Documentation/AddOns/released/Kafka/Configuremodularinputs](http://docs.splunk.com/Documentation/AddOns/released/Kafka/Configuremodularinputs)

**Step 4:** Search Kafka Data on Splunk

*   On Splunk Web, run search: index=kafkadata sourcetype="kafka:topicEvent"

**Note:**

![7.3 Search Kafka Data on Splunk](img/7.3.4.png)

<a class="jump_target" name="7.4"></a>

### 7.4 How to Use Splunk HEC with Kafka

**Step 1:** Create Splunk HEC Data Input

*   Splunk Web --> Settings --> Data Input --> HTTP Event Collector --> Global Settings --> Change the following settings:

    All Token: Enabled
    Default Source Type: access_combined
    Default Index = kafkadata
    Default Output Group = None
    HTTP Port Number: 9088

*   Splunk Web --> Settings --> Data Input --> HTTP Event Collector --> New Token --> Change the following settings:

    **Select Source**
    Name: kafka_hec_token

    **Input Settings**
    Source type: Automatic
    Select Allowed Indexes: kafkadata
    Default Index: kafkadata

    **Review**
    ![HTTP Event Collector Token Settings](img/7.4.1.png)
    **Submit**
    Note down the Token Value (For example: 6F6A1A06-4C52-4208-BD50-9A32885518D6)
    ![7.4 Token Value](img/7.4.2.png)

**Step 2:** Create Topic and Start Producer/Consumer

*   Start ZooKeeper Server

    <div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/zookeeper-server-start.sh config/zookeeper.properties</div>

*   Start Kafka Server

    <div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-server-start.sh config/server.properties</div>

*   Create a Topic

    <div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic kafka_hec</div>

    <div>To view the topics that we have created, we can run the list topic command:</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --list --zookeeper localhost:2181</div>

*   Send Some Messages

    <div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-console-producer.sh --broker-list localhost:9092 --topic kafka_hec</div>

    <div class="command">> This is kafka_hec message 1</div>

    <div class="command">> This is kafka_hec message 2</div>

    <div class="command">> This is kafka_hec message 3</div>

**Step 3:** Configure Kafka Connect

*   <div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

    <div class="command">[root@localhost kafka_2.11-0.11.0.0]# mkdir splunk_kafka_connect</div>

*   Copy Splunk Kafka Connect into the container

    <div class="command">scp -P 2122 kafka-connect-splunk.tar.gz root@127.0.0.1:/opt/kafka_2.11-1.0.0/splunk_kafka_connect</div>

*   Untar the kafka-connect-splunk.tar.gz package and navigate to the kafka-connect-splunk directory

    <div class="command">**root@DF01:/opt/kafka_2.11-1.0.0/splunk_kafka_connect# tar xvzf kafka-connect-splunk.tar.gz**</div>

*   Adjust values for bootstrap.servers and plugin.path inside config/connect-distributed-quickstart.properties to fit your environment. Default values should work for experimentation

*   Start Kafka Connect

    <div class="command">**./bin/connect-distributed.sh config/connect-distributed-quickstart.properties**</div>

*   Run the following command to create connector tasks. Adjust topics , tasks.max , indexes , sources , sourcetypes and hec settings to fit your deployment
*   To POST a new settings based on our Splunk HEC token and port you can use this example:

    <div class="command">**curl localhost:8083/connectors -X POST -H "Content-Type: application/json" -d '{ "name": "kafka-connect-splunk", "config": { "connector.class": "com.splunk.kafka.connect.SplunkSinkConnector", "tasks.max": "3", "topics": "kafka_hec", "splunk.sourcetypes": "access_combined", "splunk.hec.uri": "http://localhost:9088", "splunk.hec.token": "47191d09-af13-4de8-a086-c9dd34bdd7bb", "splunk.hec.raw": "false", "splunk.hec.ack.enabled": "false", "splunk.hec.ssl.validate.certs": "false", "splunk.hec.max.batch.size": "3", "splunk.hec.threads": "3", "splunk.hec.track.data": "false" } }'**</div>

![](img/7.4.3.0.png)

For example, if splunk.hec.max.batch.size is 3 and we have 7 messages in the producer, then we will only be able to see 6 messages on Splunk.
Only when the number of messages in the producer is equal or greater than 9, we will be able to view the 7th message on Splunk.

![](img/7.4.3.1.png)

**Note:** For mass message input, please refer to the HA section of the documentation

**Step 4:** Validate Kafka HEC Input on Splunk

*   Run Search: index = kafkadata sourcetype=access_combined
![](img/7.4.4.png)

<a class="jump_target" name="8."></a>

## 8\. How to Process Data from Nifi on Splunk

<a class="jump_target" name="8.1"></a>

### 8.1 Description

This section we will demonstrate two use cases:

The first use case will enable you to consume messages from Apache Nifi with the ability to manipulate the messages before consuming them into Splunk indexer. In this section, we will have sample web access combined data with different status codes. Events with unsuccessful status codes will be sent to Splunk through HTTP Event Collector, others will be sent to Splunk through TCP Protocol.

The second use case will demonstrate how to use Apache Nifi to extract data from Splunk (REST API) to populate data into external platforms, such as Hadoop, Databases, etc. In this specific case, we extract data from Splunk to populate data into Kafka. We will be able see the extracted data on our Kafka consumer on Terminal.

<a class="jump_target" name="8.2"></a>

### 8.2 How to Configure Splunk for Nifi

**Step 1:** Create a New Splunk Index

*   Settings --> Indexes --> New Index --> Change the following settings:

    Index Name: nifidata
    Max Size of Entire Index: 500 MB

**Step 2:** Index TCP Data

*   Settings --> Data Inputs --> TCP --> New --> Change the following settings:

    **Select Source**
    TCP
    Port: 9997

    **Input Settings**
    Sourcetype: web access_combined
    App Context: Search & Reporting
    Method: DNS
    Index: nifidata

    **Review**
    ![TCP Data Input Review](img/8.2.1.png)
    **Done**

**Step 3:** Index HTTP Event Collector Data

*   Settings --> Data Inputs --> HTTP Event Collector --> New Token --> Change the following settings:

    **Select Source**
    Name: nifi_hec

    **Input Settings**
    Sourcetype: Automatic
    Select Allowed Indexes: nifidata
    Default Index: nifidata

    **Review**
    ![HEC Data Input Review](img/8.2.2.png)
    **Submit**
    Note down the HEC Token Value (We will use it inside Nifi)

<a class="jump_target" name="8.3"></a>

### 8.3 Start Nifi UI

**Step 1:** Pre-configuration

*   <div class="command">[root@localhost /]# cd /opt/nifi-1.4.0/bin/</div>

    <div class="command">[root@localhost bin]# vi nifi-env.sh</div>

    <div>change settings: <span class="command">export JAVA_HOME=/usr</span></div>

*   <div class="command">[root@localhost nifi-1.4.0]# cd conf</div>

    <div class="command">[root@localhost conf]# vi nifi.properties</div>

    <div>change settings: <span class="command">nifi.web.http.port=9090</span></div>

    **Note:** Nifi default port 8080 is already taken, so we assign port 9090 to Nifi.
*   <div class="command">[root@localhost nifi-1.4.0]# bin/nifi.sh run</div>

**Step 2:** Browse to Nifi UI

*   [http://localhost:9090/nifi/](http://localhost:9090/nifi/)
**Note:**

[https://nifi.apache.org/docs/nifi-docs/html/getting-started.html](https://nifi.apache.org/docs/nifi-docs/html/getting-started.html)

**Step 3:** Import an Existing Template

*   From Operate Palette (on the left), click Upload Template icon. Then Select Template “Splunk_HEC_TCP_RESTQuery.xml” from local computer (in this case).
*   Drag the “Templates” window to the middle of the Canvas, Choose Template “Splunk_HEC_TCP_RESTQuery” (in this case).
![8.3 Upload and Drag the Template](img/8.3.1.png)

*   Zoom in to see the details.
![8.3 Zoom in for Details](img/8.3.2.png)

<a class="jump_target" name="8.4"></a>

### 8.4 How to Configure Nifi Processors for Use Case – Manipulating Data before Consuming into Splunk

On Nifi UI

*   **TailFile**
    Right Click TailFile Processor --> Configure --> Properties
    File(s) to Tail: /opt/nifi-1.4.0/splunk_sample_data/access1.log
    **Note:** This is the path where we store the TailFile in our VM file system.
*   **SplitText**
    Right Click SplitText Processor --> Configure --> Properties
    Line Split Count: 1
    **Note:** This processor will split each line into a single event.
*   **ExtractText**
    Right Click ExtractText Processor --> Configure --> Properties
    Status 3xx-5xx: .*?["][ ]([3,4,5][0-9][0-9])[ ]
    **Note:** This processor will separate the events into 2 streams according to their status code. For events with status code matching the Regular Expression .*?["][ ]([3,4,5][0-9][0-9])[ ], they will be sent to the matched queue processor, otherwise will be sent to unmatched queue processor.
*   **PutSplunk TCP Status 2xx**
    Right Click PutSplunk TCP Status 2xx Processor --> Configure --> Properties
    Hostname: localhost
    Port: 9997 (Splunk TCP Port)
    Protocol: TCP
    **Note:** All the event data with status code 2xx from ExtractText Processor will be sent to Splunk using TCP Protocol
*   **Splunk HEC Status 3xx-5xx**
    Right Click Splunk HEC Status 3xx-5xx Processor --> Configure --> Properties
    HTTP Method: POST Remote URL: [http://localhost:9088/services/collector/raw?sourcetype=access_combined](http://localhost:9088/services/collector/raw?sourcetype=access_combined)
    Authorization: Splunk {Token Value} (from 8.2 Step 3)
    X-Splunk-Request-Channel: {App specific UUID used by HEC -- generate your own using 'uuidgen' in Linux}
    **Note:** Splunk HTTP Port is configured to be 9088 and all HTTP input from this port will have a defined sourcetype of access_combined.

<a class="jump_target" name="8.5"></a>

### 8.5 How to Validate input from Nifi

**Step 1:** Start (right click each processor --> Start) the following processors IN ORDER:

*   TailFile --> SplitText --> ExtractText --> PutSplunk TCP Status 2xx --> Splunk HEC Status 3xx-5xx

**Note:**

*   Wait for a few seconds before starting the next one and pay attention to the byte change under Read/Write row.
*   By default, the TailFile processor only run once to process the data in "access1.log". If you want to re-test the nifi processors, please STOP TailFile processor first, then right click TailFile processor --> Configure --> Properties --> change the “File(s) to Tail” to “/opt/nifi-1.4.0/splunk_sample_data/access2.log” or vice versa. We have the same data in both file “access1.log” and “access2.log” for your testing. You can easily switch between these two files.
![8.5 Start Nifi Processors](img/8.5.1.png)

**Step 2:** Validate input on Splunk

*   Run Search: index=nifidata
    This is an overview of all data from Nifi. We can notice there are 2 sources.
![8.5 Overview of All Data from Nifi](img/8.5.2.png)

*   Run Search: index=nifidata status=2*
    We can notice there is only 1 source now. All the events with status code 2xx come from source = tcp:9997
![8.5 Nifi Data with Status Code 2xx](img/8.5.3.png)

*   Run Search: index=nifidata NOT status=2*
    We can notice there is only 1 source now. All the events with status code 3xx – 5xx come from source = http:nifi_hec.
![8.5 Nifi Data with Status Code 3xx-5xx](img/8.5.4.png)

**Step 3:** Create a Splunk Report

*   Run Search: index="nifidata" source="http:nifi_hec" | top limit=10 status
           Visualization: Bar Chart
    Save As Report: Top Errors Status Code - Nifi
            Permissions: All Apps
![8.5 Top Nifi Status Code Report](img/8.5.5.png)

<a class="jump_target" name="8.6"></a>

### 8.6 How to Configure Nifi Processors for Use Case – Extract Data from Splunk (REST API) to Populate Data into External Platforms

On Nifi UI

*   **GetSplunk**

*   **PublishKafka**

<a class="jump_target" name="8.7"></a>

### 8.7 How to Validate input from Nifi

**Step 1:** Start ZooKeeper/Kafka Server, Create Topic, Start Consumer on Terminal

*   Start ZooKeeper Server

<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/zookeeper-server-start.sh config/zookeeper.properties</div>

*   Start Kafka Server

<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-server-start.sh config/server.properties</div>

*   Create a Topic

<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic splunknifi</div>

<div>To view the topics that we have created, we can run the list topic command:</div>

<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --list --zookeeper localhost:2181</div>

*   Start a Consumer

<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>

<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic splunknifi --from-beginning</div>

**Step 2:** Start (right click earch processor --> Start) the following processors:
    GetSplunk --> PublishKafka

**Step 3:** View the data output on Kafka Consumer (Terminal on the bottom right below)

![8.7 Final Layout of Terminals](img/8.7.1.png)

*   **Note:** The consumer should keep running until we kill it explicitly using “Control + C”. It is highly recommended to stop it shortly after to examine the data.

<a class="jump_target" name="9."></a>

## 9\. Overview

<a class="jump_target" name="9.1"></a>

### 9.1 Report Overview

*   So far, we have created reports from data from Hadoop, MySQL, Nifi and Splunk itself (index=splunkaccesscombine). We can view them under Splunk Web --> Reports.
![9.1 Report Overview](img/9.1.1.png)

<a class="jump_target" name="9.2"></a>

### 9.2 Dashboard Overview

*   Now we can create a dashboard from all the reports we have created (**please make sure Hadoop servers and MySQL server are ACTIVE**):
    Splunk Web --> Dashboards --> Create New Dashboards --> “Splunk Data Fabric Integration Sandbox Demo” --> + A Panel --> New from Report:

1.  Top 5 Status Type – Splunk (Data from Splunk)
2.  Top 5 Status Type Archive – Hadoop Data Roll (Data from Hadoop Data Roll)
3.  Top 10 Customer City – Hadoop (Data from Hadoop)
4.  World Popular Languages – MySQL (Data from MySQL)
5.  Top Errors Status Code - Nifi (Data from Nifi)
![9.2 Dashboard Overview](img/9.2.1.png)

</div>

