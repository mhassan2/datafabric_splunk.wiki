$Format:%ci$ ($Format:%h$)
<div class="main">

![logo.png](img/logo.png)®
# Splunk Data Fabric Integration Sandbox Tutorial

![red-line.png](img/red-line.png)
<a class="jump_target" name="1.">
## 1\. Introduction
In an effort to assist our customers to integrate Splunk with Hadoop, MySQL RDBMS, Kafka, Nifi and other software components, we developed Splunk Data Fabric Integration Sandbox virtual environment. The purpose of the Sandbox is to correlate the components that make up the Splunk data fabric embrace initiative process. The practitioners can now immediately try and experience the power of a Splunk integration with different external software components like Hadoop, MySQL RDBMS, Kafka, and Nifi, with the ability to search, visualize and analyze the pre-populated data. There is no hassle of setting them up separately!<br>

[![IMAGE ALT TEXT HERE](http://img.youtube.com/vi/YOUTUBE_VIDEO_ID_HERE/0.jpg)](http://www.youtube.com/watch?v=YOUTUBE_VIDEO_ID_HERE)

<a class="jump_target" name="1.1"></a>

### 1.1 Prerequisites

*   Install Docker according to your operating system instructions.<br>
*   Follow instructions on this GitHub repo to expand the size of docker storage.<br>
*   Datasets Used: pre-loaded tutorial datasets.<br>
*   In this tutorial, the sandbox is to be installed on Docker container without GUI (graphical user interface).<br>
*   Docker build image uses Debian Jessie.<br>
*   By default the container is binded to *docker-host's* (laptop) loopback address 127.0.0.1<br>
*   Inside the container, many services are using *container's* loopback address.<br>
*   Password required for all process in this tutorial is preset to be “splunk123” for the root user.<br>

<a class="jump_target" name="1.2"></a>

### 1.2 Outline

*   Pre-Configuration<br>
*   Process data from Hadoop on Splunk<br>
*   Process data from MySQL RDMBS on Splunk<br>
*   Process data from Kafka on Splunk<br>
*   Process data from Nifi on Splunk<br>

<a class="jump_target" name="1.3"></a>

### 1.3 :hand: Very Important Note

__*All sample data already loaded into the container according to the following tutorial steps. For practice or customization purpose, you are welcome to follow the steps and change the variables accordingly with your datasets.*__<br>

__*Through out this document there are references to stopping /starting services. There are two methods to accomplish this task. Either using the native commands (ex: /opt/hadoop-2.9.0/sbin/start-dfs.sh) or using custom init.d scripts created for this container under /etc/init.d/ (ex: /etc/init.d/hadoop start). Startup scripts under /etc/init.d add additional functionality you may (or may not) need! Here is the difference:*__ <br>
*1. In case of /etc/init.d/hadoop, this init.d script it will automatically start yarn*<Br>
*2. In case of /etc/init.d/kafka, this init.d script will automatically start zookeeper*<br>
*3. If this is the first startup; init.d script will force importing the sample dataset for this particular service.*<br>
*4. Init.d scripts will sync the status of the service with supervisord (process 1).*<br>
*5. Init.d scripts are used by supervisord to detect the status of the service.*<br>
*6. Init.d scripts will refuse to start the service if the passed ENV variable (during docker run) is set to "NO" (ex: MYSQL=NO, will prevent mysqld from starting).*<br>

<a class="jump_target" name="2."></a>

![red-line.png](img/red-line.png)
## 2\. Pre-Configuration Setup

<a class="jump_target" name="2.1"></a>

### 2.1 Login into container

Step 1: Download and Install on your host operating system<br>
:link: Linux: https://docs.docker.com/engine/installation/linux/docker-ce/ubuntu/<br>
:link: OSX: https://docs.docker.com/docker-for-mac/install/<br>
:link: Data Fabric Integration project: [https://github.com/mhassan2/datafabric_splunk](datafabric_splunk)<br>

*   Click on Docker --> Preferences --> Advanced<br>

![docker-preferences.png](img/docker-preferences.png)<br>

*   Allocate all available  CPU and memory to docker<br>

![2.1.2.png](img/2.1.2.png)<br>


*   Pull the image and run the container (~5 minutes for the first pull):<br>
```go
docker run -d --name=DF01 --hostname=DF01 -p 2122:22 -p 8000:8000  -p 8088:8088 -p 9090:9090 -p 50070:50070 -p 8042:8042 -p 19888:19888 -e NIFI="NO" -e KAFKA="NO" -e ZK="NO" splunknbox/splunk_datafabric
```
*   At this point you should see "Status: Downloaded newer image for splunknbox/splunk_datafabric:latest" message once you are done.<br>

*   Explanation of ports used in docker run command:<br>
    Splunk port: 8000<br>
    Hadoop Yarn port: 8088<br>
    Hadoop HDFS port: 50070<br>
    Nifi port: 9090<br>
    <div class="command">To prevent a service from staring set one or more evironmental variables to "NO":</div>
    (example: docker run ....  -e MYSQL=NO .... )<br>
    NIFI<br>
    KAFA<br>
    HDFS<br>
    MYSQL<br>
    ZK<br>

:hand: If you enable all services (by omitting all ENV VARs in docker run) and this is your first run, please allow 45 seconds for all services to start and load the datasets. Subsequent starts are immediate.<br>

*   Login into the container using native docker command (preferred):<br>
```Go
docker exec -ti DF01 /bin/bash
```
*   Alternatively you can also login into the container using ssh (on port 2122)
):<br>
```Ruby
ssh -p 2122 root@localhost
password: (enter splunk123)
```

:link: Docker reference commands: [https://docs.docker.com/engine/reference/commandline/docker/](https://docs.docker.com/engine/reference/commandline/docker/)<br>



| Action | Example |
|--------|--------|
| Stop container: | docker stop DF01|
|Start container: | docker start DF01|
|Delete container: | docker rm -f DF01|
|Delete image: | docker rmi splunknbox/splunk_datafabric|
|List all containers: | docker ps –a|
|List all images: | docker images|
|Copy files:      | docker cp myfile.txt  DF01:/tmp|
<br>

:no_entry: _PLEASE DO NOT DISABLE SSH. Even though docker best practices is not to install sshd, however, Hadoop uses rsync (sshd) to communicate with the nodes. It is recommended that you use Docker native commands to login or copy files to the container. So instead of "ssh -p 2122 root@localhost use" use "docker exec -ti DF01:/bin/bash". Instead of using "scp" use "docker cp" command._ <br>

<a class="jump_target" name="2.2"></a>


### 2.2 How to Start / Stop Splunk

*   Start Splunk
```vim
/etc/init.d/splunk start    [Not recommended: /opt/splunk/bin/splunk start]
```
*   Stop Splunk
``` vim
/etc/init.d/splunk stop     [Not recommended: /opt/splunk/bin/splunk start]
```
*   Check Splunk Status
```vim
/etc/init/d/splunk status    [Not recommended: /opt/splunk/bin/splunk status]
```

*   Browse Splunk Web interface: [http://localhost:8000/](http://localhost:8000/)<br>
    Username: admin<br>
    Password: splunk123<br>

:warning: When splunkd starts you will see this message “The Splunk web interface is at http://DF01:8000”. Please be aware that DF01 hostname is only visible inside the container. To access Splunk Web from your host machine (i.e. laptop) use: http://localhost:8000 <br>

<a class="jump_target" name="3."></a>

![red-line.png](img/red-line.png)
## 3\. How to Process Data from Hadoop on Splunk

<a class="jump_target" name="3.1"></a>

### 3.1 Description

This lab will enable you to configure *Splunk Analytics for Hadoop* with Yarn. At the end of this section, you should be able to create a report running MapReduce Job.<br>

<a class="jump_target" name="3.2"></a>

### 3.2 How to start / stop Hadoop

Hadoop Distributed File System (HDFS):<br>

*   Start NameNode daemon and DataNode daemon<br>
```ruby
/etc/init.d/hadoop start    [Not recommended: /opt/hadoop-2.9.0/sbin/start-dfs.sh]
```
*   Stop NameNode daemon and DataNode daemon<br>
```ruby
/etc/init.d/hadoop stop    [Not recommended: /opt/hadoop-2.9.0/sbin/stop-dfs.sh]
```
*   Browse the web interface for the NameNode: [http://localhost:50070/](http://localhost:50070/)<br>

YARN:<br>

*   Start ResourceManager daemon and NodeManager daemon<br>
```ruby
/etc/init.d/yarn start  [Not recommended: /opt/hadoop-2.9.0/sbin/start-yarn.sh]
```
*   Stop ResourceManager daemon and NodeManager daemon<br>
```ruby
/etc/init.d/yarn stop  [Not recommended: /opt/hadoop-2.9.0/sbin/stop-yarn.sh]
```
*   Browse the web interface for the ResourceManager: [http://localhost:8088/cluster](http://localhost:8088/cluster)<br>

<a class="jump_target" name="3.3"></a>

### 3.3 How to Load Data into HDFS

:warning: As mention in Section 1.3, the data in this tutorial have been loaded in HDFS already, which means the following steps have been implemented. You can change the variables accordingly with your own data sets to follow the steps (after you Login into the container).<br>

```ruby
docker exec DF01 /bin/bash    OR  ssh -p 2122 root@localhost
```

Step 1: Install Data (Hunkdata.json.gz) on the container<br>
```Ruby
wget -O /tmp/Hunkdata.json.gz http://www.splunk.com/web_assets/hunk/Hunkdata.json.gz
```

Step 2: Put the data set into HDFS using hadoop __-put__ command:<br>
```ruby
/opt/hadoop/bin/hdfs dfs -mkdir -p /user/root/data/
/opt/hadoop-2.9.0/bin/hdfs dfs -put /tmp/Hunkdata.json.gz /user/root/data
/opt/hadoop-2.9.0/bin/hdfs dfs -chmod -R 777 /user
/opt/hadoop-2.9.0/bin/hadoop fs -chown -R splunk:splunk hdfs://localhost:8020/user/
```
:link: hdfs dfs <args> is a synonym for Hadoop fs <args> if HDFS is being used. For more Hadoop File System (FS) shell commands, please refer to:
[https://hadoop.apache.org/docs/r2.9.0/hadoop-project-dist/hadoop-common/FileSystemShell.html#ls](https://hadoop.apache.org/docs/r2.9.0/hadoop-project-dist/hadoop-common/FileSystemShell.html#ls)<br>

Step 3: Confirm the data in the file system<br>

*   Option 1 -From the container run:<br>
```ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -ls /user/root/data
```
![3.3 Hadoop File Structure](img/3.3.1.png)

*   Option 2 -Using NameNode Web Interface [http://localhost:50070/](http://localhost:50070)<br>
Utilities (drop-down menu) --> Browse the file system --> user --> root --> data --> Hunkdata.json.gz<br>

:bulb: Extra Step For Debugging:<br>

*   If you encounter errors like *“Cannot delete xxx (file) Name node is in safe mode.”* when trying to remove directory or file, please run the following command to turn off safe mode.
*   From the container run:<br>
```ruby
/opt/hadoop-2.9.0/bin/hdfs dfsadmin -safemode leave
```
<a class="jump_target" name="3.4"></a>

### 3.4 How to Configure *Splunk Analytics for Hadoop*

Step 1: Collect the setting output of the following variables<br>

*  Find Java Home [should be: __/usr/lib/jvm/oracle-8-oracle__]<br>
```ruby
which java  OR  $echo JAVA_HOME
```

*   Find Hadoop Home [should be __/opt/hadoop-2.9.0__]<br>
```Ruby
echo $HADOOP_HOME
```

*   Find Hadoop (Yarn) Version [should be __2.9.0__]<br>
```Ruby
ls -l /opt/
```

*   Find NameNode File System [should be __hdfs://localhost:8020__]<br>
```Ruby
Browse to ResourceManager Conf file: http://localhost:8088/conf
Look for the value of “fs.defaultFS”
```
*   Find ResourceManager Address [should be __localhost:8032__] <br>
```Ruby
Browse to ResourceManager Conf file: http://localhost:8088/conf
Look for the value of “yarn.resourcemanager.address”
Always replace DF01 with localhost
```

*   Find Resource Scheduler Address [should be __localhost:8030__]<br>
```Ruby
Browse to Yarn ResourceManager Conf file: http://localhost:8088/conf
Look for the value of “yarn.resourcemanager.scheduler.address”
Always replace DF01 with localhost
```

Step 2: Configure Splunk Provider for Hadoop<br>

*   Browse to Splunk Web: [http://localhost:8000/](http://localhost:8000/)<br>
Settings --> Virtual indexes --> Providers --> New Provider<br>

*   Configure the UI based on the above setting output we have collected. We will assign path value “__/user/root/splunkmr__” to HDFS Working Directory as Hadoop’s workspace.<br>

![3.4 Splunk Provider for Hadoop Settings](img/3.4.1.png)

:bulb: For better performance, please change the value of “__vix.env.HADOOP_HEAPSIZE__” from __512__ to __1024__ under “Additional Settings”.<br>

*   Click on <img align="center"  src="img/save.png">

Step 3: Configure Splunk Virtual Index (vidx) for Hadoop<br>

*   Browse to Splunk Web: ([http://localhost:8000/](http://localhost:8000/))<br>
Settings --> Virtual indexes --> Virtual Indexes --> New Virtual Index<br>
*   Create a new Virtual Index called “__orders__”. Point the new Virtual Index to our sample data file (Hunkdata.json.gz) which is under “__/user/root/data__”.<br>

![3.4 Splunk Virtual Index for Hadoop](img/3.4.3.png)

<a class="jump_target" name="3.5"></a>

### 3.5 How to Run a *Splunk Analytics for Hadoop* Search and Validate Effective MapReduce Jobs

Step 1: Run a *Splunk Analytics for Hadoop* Search<br>

:mag_right: Run splunk search [__Time range__: ALL]<br>
```Ruby
index=orders
```
We will be able to see all the field/value pairs.<br>

Step 2: Run a Search requiring MapReduce Job<br>

*   To validate that we are running MapReduce jobs we need to meet the following two requirements:
    1.  A search including Splunk Transforming Commands, such as “__stats__” or “__top__”, etc.
    2.  Under “smart mode”

:mag_right: Run a MapReduce Job search [__Time range__: ALL. __Visualization__: Pie Chart. __Mode__: Smart]:<br>
```Ruby
index=orders| top limit=10 "customer.city"
```
:bar_chart: __Save As Report__:<br>
```Ruby
Title: "Top 10 Customer City - Hadoop"
Permissions: "All Apps"
```

Error Workaround If you encounter the following error "*Name Node is in Safe Mode*":<br>

![3.5 Possible Error when Running MapReduce Job](img/3.5.1.png)

*   Please run the following command to turn off safe mode.<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfsadmin -safemode leave
```
*   Re-run the Splunk search<br>

Step 3: Validate Effective MapReduce Jobs (or debug other issues)<br>

*   Option 1: On Splunk Web, look for a green check mark in front of the total number of events under the search bar<br>

![3.5 MapReduce Job Validation on Splunk Web](img/3.5.2.png)

*   Option 2: On Splunk Web, Job (drop-down menu) Inspect Job search.log look for “job.name=SPLK_”
*   Option 3: On ResourceManager Web ([http://localhost:8088/cluster](http://localhost:8088/cluster))<br>
Cluster --> FINISHED --> job starts with “SPLK_” --> FinalStatus -->
SUCCEEDED<br>

<a class="jump_target" name="3.6"></a>

### 3.6 How to Examine the Change of File System Structure on HDFS

Step 1: Look at HDFS Working Directory to see what folders it contains<br>

*   Under hadoop_provider, the flag “__HDFS Working Directory__” is set to path value **/user/root/splunkmr** as Hadoop’s workspace, thus we can look under this newly created directory through the following hadoop command:<br>
```Ruby
/opt/thadoop-2.9.0/bin/hdfs dfs -ls /user/root/splunkmr
```
![3.6 HDFS Working Directory](img/3.6.1.png)

dispatch = location of temp results from MR Jobs<br>
packages = location of SplunkD (will be sent to data nodes)<br>
bundles = location of configurations (will be sent to data nodes)<br>

Step 2: Look under Datanode<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -ls /tmp
```

![3.6 Datanode File Structure](img/3.6.2.png)

/tmp/splunk is the location of Splunkd on each datanode<br>
Flag = vix.splunk.home.datanode<br>

Error Workaround: if you encounter other types of Errors while running MapReduce jobs, please try the following steps IN ORDER for potential fix:<br>
```Ruby
/etc/init.d/yarn stop
/etc/init.d/hadoop stop
/etc/init.d/yarn start
/etc/init.d/hadoop start
```
:no_entry: _PLEASE DO NOT POWER OFF the container without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the container (please refer to the following two commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data__.<br>

:bulb: To stop ALL services in the container at the same time (kafka,hdfs, zookeeper, MySQL,splunk...etc):<Br>

```Ruby
supervisorctl stop all
```

<a class="jump_target" name="4."></a>

![red-line.png](img/red-line.png)
## 4\. Hadoop – Best Practice to Improve Performance

<a class="jump_target" name="4.1"></a>

### 4.1 Description

This lab will enable you to measure the performance improvement you gain with Report Acceleration and with extracting time from HDFS. The goal of the date-time extraction before searching is to improve performance by narrowing down the size of data being searched and analyzed.<br>

<a class="jump_target" name="4.2"></a>

### 4.2 How to Extract Time from HDFS

Step 1: Create HDFS Structure with date structure and upload Avro files<br>

We first put two Avro files in HDFS under path: /user/root/data/avro after the following steps:<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -mkdir /user/root/data/avro
/opt/hadoop-2.9.0/bin/hdfs dfs -mkdir /user/root/data/avro/20170731
/opt/hadoop-2.9.0/bin/hdfs dfs -mkdir /user/root/data/avro/20170801
```
After the above steps, the final directory will be like this (run the following command):<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -ls -R /user/root/data/avro
```
![4.2 HDFS File Directory](img/4.2.1.png)

Step 2: Create Virtual Index and configure date extraction<br>

Splunk Web --> Settings --> Virtual indexes --> Virtual Indexes --> New Virtual Index --> Change the following settings:<br>

Name: avrodata<br>
Provider: hadoop_provider<br>

*   Path:<br>
__Path to data in HDFS__:
    ```/user/root/data/avro```<br>
__Recursively process the directory__:
  ```checked```<br>
 __Whitelist__:
``` \.avro$ ```<br>
__Customized timestamp format__:
    ```checked```<br>

*   Time:<br>
    __Time capturing regex__:
    ``` .*?/avro/(\d+)/.* ```<br>
    __Time Format__:
    ```yyyyMMdd```<br>
    __Time Adjustment__:
    ```0 second(s)```<br>
    __Time Range__:
    ```1 day(s)```<br>

*   Click on <img align="center"  src="img/save.png">

![New Virtual Index Settings](img/4.2.2.png)

Step 3: Validate Performance Improvement<br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>

```Ruby
index=avrodata | top limit=20 ip
```
Job --> Inspect Job --> Note down runtime<br>
This search has completed and has returned 20 results by scanning 8,649 events in xx seconds<br>

:mag_right: Run splunk search [__Time range__: since 8/1/17]:<br>
```Ruby
index=avrodata | top limit=20 ip
```

Job --> Inspect Job --> Note down runtime<br>
This search has completed and has returned 20 results by scanning 4,319 events in xx seconds.The second search should run faster and scan fewer events from HDFS.<br>

<a class="jump_target" name="4.3"></a>

### 4.3 How to Enable Report Acceleration

Step 1: Run and Inspect a Search<br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=orders | stats avg(items{}.price) by items{}.category
```
*   Inspect Job: Job (drop-down menu) --> Inspect Job --> Note down runtime<br>
    This search has completed and has returned 5 results by scanning 684,086 events in 84.194 seconds<br>

Step 2: Enable Acceleration<br>
:bar_chart: __Save As Report__<br>
```Ruby
Title: "Average Price by Category"
Accelerate Report: "Check (to enable)"
Summary Range: "All Time"
```

![4.3 Report Acceleration](img/4.3.1.png)

Step 3: Initial Inspection<br>

*   Splunk Web --> Reports --> Average Price by Category --> Open in Search --> Job --> Inspect Job --> Note down runtime<br>
    This search has completed and has returned 5 results by scanning 684,086 events in 60.665 seconds<br>
    Note: At this moment, the report is not accelerated yet. Please just wait for 5 minutes.<br>

Step 4: Re-inspection<br>

*   Splunk Web --> Reports --> Average Price by Category --> Open in Search --> Job --> Inspect Job --> Note down runtime<br>
    This search has completed and has returned 5 results by scanning 684,086 events in 5.735 seconds<br>
    Note: This time, the report should be returned within few seconds.<br>

<a class="jump_target" name="4.4"></a>

### 4.4 Examine the Runtime of Report Acceleration

*   Job Inspector<br>
Job --> Inspect Job --> Check to see whether output comes from __erp.hadoop_provider.cache.bytes__<br>

![4.4 Report Acceleration Job Inspector](img/4.4.1.png)

*   Splunk Web --> Settings --> Report Acceleration Summaries --> (click) Summary ID<br>

![4.4 Report Acceleration Summaries](img/4.4.2.png)

*   Navigate to the HDFS Path “__/user/root/splunkmr/cache__” to examine the file Splunk created and is storing under this directory using command:<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -ls /user/root/splunkmr/cache
```

![4.4 Report Acceleration HDFS Path](img/4.4.3.png)

*   ResourceManager Web ([http://localhost:8088/cluster](http://localhost:8088/cluster)) --> Cluster --> FINISHED<br>
    Look for jobs started with “SPLK_”, which are based on our first two searches. However, any additional search based on Report Acceleration SHOULD NOT generate any NEW jobs.<br>

```Ruby
/etc/init.d/yarn stop
/etc/init.d/hadoop stop
```
:no_entry: _Please DO NOT POWER OFF the container without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the container (please refer to the following 2 commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data_.<br>

<a class="jump_target" name="5."></a>

![red-line.png](img/red-line.png)
## 5\. Hadoop Data Roll – How to Archive Indexed Data from Splunk into HDFS

<a class="jump_target" name="5.1"></a>

### 5.1 Description

This lab will enable you to archive indexed data from Splunk to HDFS to meet your data retention policies without using valuable indexer space. Meanwhile, the archived data will still be searchable, and this section will also show you how to search the archived data.<br>

<a class="jump_target" name="5.2"></a>

### 5.2 How to Load and Index Data into Splunk

Step 1: Copy the Data (accesscombined.json) into the container. From your docker host run:<br>
```Ruby
docker cp accesscombined.json DF01:/tmp
```

Step 2: Create a New Splunk Index<br>

*   Settings --> Indexes --> New Index --> Change the following settings:<br>
    __Index Name__:splunkaccesscombine<Br>
    __Max Size of Entire Index__: 500 MB<br>

Step 3: Index the Raw Data<br>

*   Settings --> Data Inputs --> Files & directories --> New --> Change the following settings:<br>

    Select Source<br>
    __File or Directory__: /tmp/accesscombined.json<br>
    __Switch to__: Index Once<Br>
    __Input Settings Index__: splunkaccesscombine<br>
    Review should look like:<br>

![5.2 Splunkaccesscombine Input Review](img/5.2.1.png)

Step 4: Examine the Indexer<br>

*   Settings --> Indexes --> splunkaccesscombine<br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=splunkaccesscombine
```
:mag_right: Run splunk search [__Time range__: ALL. __Visualization__: Column Chart]:<br>
```Ruby
index=splunkaccesscombine | top limit=5 "result.status_type"
```
:bar_chart: __Save As Report__:<br>
```Ruby
Title: "Top 5 Status Type - Splunk"
Permissions: "All Apps"
```

<a class="jump_target" name="5.3"></a>

### 5.3 How to Archive the indexed “splunkaccesscombine” Data into HDFS

Step 1:<br>

*   Settings --> Virtual Indexes --> Archived Indexes --> New Archived Indexes<br>
Change the following settings:<br>
```Ruby
Splunk Index(es): "splunkaccesscombine"
Archived Index Name Suffix: "_archive"
Destination Provider: "Hadoop_provider"
Destination Path in HDFS: "/user/root/archive/"
Order Than: "1 hour(s)"
Enable Unified Search: "DO NOT SELECT"
```

![5.3 Archived Index Setting](img/5.3.1.png)

Step 2:
*   Settings --> Virtual Indexes --> Select Archived Indexes Tab --> In Max Bandwidth (Provider) Column click on "unlimited" --> Find Archiving Settings section (middle)<br>
Change the following settings:<br>

__Enable Archive Bandwidth Throtting__: Select<br>
__Max Archiving Bandwidth__: 1 Mbit/s<br>

![5.3 Archiving Settings](img/5.3.2.png)

Step 3: Manually Trigger the Archiving Process<br>

Note: Archiving indexed data from Splunk to HDFS requires the bucket to be in the Warm or Cold state. Therefore, we can either wait for one day or restart Splunk.<br>

*   Restart Splunk to force the buckets to change from Hot to Warm: Settings --> Server Control --> Restart Splunk<br>
*   Run archivingbuckets manually in the search bar:<br>
:mag_right: Run splunk search [__Time range__: ALL]<br>
```Ruby
| archivebuckets forcerun=1
```

Please make sure you wait until the search job is finished. It might take a few minutes.<br>

:pencil: Every 60 minutes, the Splunk Archiver App on each indexer should execute the search "__| archivebuckets__”. Manually running this search command “__| archivebuckets forcerun=1__” will trigger bucket copying from the indexer to HDFS. Forcing archiving is similar to this hadoop command:<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -put bucket /user/root/archive
```

![5.3 Manually Trigger the Archiving Process](img/5.3.3.png)

Step 4: Examine the Archived Data<br>

*   Splunk archiver Overview: Settings --> Virtual Indexes --> Archived Indexes --> View Dashboards<br>
    This option directs you to the Splunk Archiver App interface to examine the archiving process.<br>

![5.3 Splunk Archiver Overview](img/5.3.4.png)

*  Browse Hadoop File System: [http://localhost:50070](http://localhost:50070)<br>
Utilities (drop-down menu) --> Browse the file system --> user --> root --> archive --> splunkaccesscombine_archive --> archive_v3 --> splunkaccesscombine --> 5C8557B3-E95C-4FA2-8817-3EF29196C006 --> 1434931200_1433548800 --> 1434240000_1433548800 --> db_1433926501_1433810160_0 --> journal.gz <br>

![5.3 Hadoop File System Overview](img/5.3.5.png)

Step 5: Verify the Archived Data are Searchable<br>

:mag_right: Run splunk search [__Time range__: ALL. __Visualization__: Column Chart]:<br>
```Ruby
index=splunkaccesscombine_archive| top limit=5 "result.status_type"
```
:bar_chart: __Save As Report__: <br>
```ruby
Title: "Top 5 Status Type Archive – Hadoop Data Roll"
Permissions: "All Apps"
```
*   ResourceManager Web ([http://localhost:8088/cluster](http://localhost:8088/cluster)) <br>
Cluster --> FINISHED --> job starts with “SPLK_” --> FinalStatus --> SUCCEEDED
<br>

```Ruby
/etc/init.d/yarn stop
/etc/init.d/hadoop stop
```

<a class="jump_target" name="6."></a>

:no_entry: _Please DO NOT POWER OFF the container without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the container (please refer to the following 2 commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data_. <br>

![red-line.png](img/red-line.png)
## 6\. How to Process Data from MySQL on Splunk

<a class="jump_target" name="6.1"></a>

### 6.1 Description

This lab will enable you to Query MySQL database using Splunk DB Connect. We will configure SQL Explorer (dbxquery), DB Inputs, DB Lookups. In the meanwhile, we should also be able to create a report using data from remote database.<br>

:warning: For working with databases from Splunk, it requires Splunk DB Connect App to help integrate structured data source with Splunk real-time machine data collection. After you’ve downloaded and installed Splunk DB Connect, the first step in the DB Connect setup process is installing a Java Database Connectivity (JDBC) database driver. In this docker container, we have pre-installed and pre-configured both Splunk DB Connect App and MySQL JDBC driver.<br>
*   You can view dbconnect app settings using CLI under the following paths:<br>
```Ruby
ls -l  /opt/splunk/etc/apps/splunk_app_db_connect/local
ls -l /opt/splunk/etc/apps/splunk_app_db_connect/drivers
```
:link: Additional info on deploying and using Splunk DB Connect:
    [http://docs.splunk.com/Documentation/DBX/3.1.0/DeployDBX/Checklist](http://docs.splunk.com/Documentation/DBX/3.1.0/DeployDBX/Checklist)<br>
:link: Additional info on installing database driver:
    [http://docs.splunk.com/Documentation/DBX/latest/DeployDBX/Installdatabasedrivers](http://docs.splunk.com/Documentation/DBX/latest/DeployDBX/Installdatabasedrivers)<br>

<a class="jump_target" name="6.2"></a>

### 6.2 Sample MySQL database

*   The sample MySQL database (world database) comes from the following link:
    [https://dev.mysql.com/doc/index-other.html](https://dev.mysql.com/doc/index-other.html)
*   We have imported the above sample data into MySQL instance on the container. For instructions of loading data into MySQL, please refer to the following link:
    [https://dev.mysql.com/doc/world-setup/en/world-setup-installation.html](https://dev.mysql.com/doc/world-setup/en/world-setup-installation.html)
*   The World Database Schema is as follows:

![6.2 The World Database Schema](img/6.2.1.png)

*   To get familiar with the Sample Data, please run the following commands after login into container:<br>
```perl
/etc/init.d/mysql start
mysql -u root -p
Enter password: splunk123
```
```Ruby
mysql> SHOW databases;
mysql> USE world;
mysql> SHOW tables;
mysql> SELECT * FROM city;
mysql> exit;
```
To stop MySQL server, run<br>

```Ruby
/etc/init.d/mysql stop
```

To check the status of MySQL server, run<br>

```Ruby
/etc/init.d/mysql status
```
<a class="jump_target" name="6.3"></a>

### 6.3 How to Configure Splunk DB Connect for MySQL

*   Start MySQL if not running:<br>
```Ruby
/etc/init.d/mysql start
```
Step 1: General Settings<br>

*   Splunk Web --> Splunk DB Connect --> Configuration --> Settings -->
    General<br>
    __JRE Installation Path(JAVA_HOME)__: /usr/lib/jvm/java-8-oracle<br>

Step 2: Drivers Settings<br>

*   Splunk Web --> Splunk DB Connect --> Configuration --> Settings --> Drivers
    Make sure MySQL driver is Installed (with green check mark).<br>

Step 3: Databases Identities<br>

*   Splunk Web --> Splunk DB Connect --> Configuration --> Databases --> Identities --> New Identity<br>

    __Identity Name__: mysql_user<br>
    __Username__: root (your MySQL username)<br>
    __Password__: splunk123 (your MySQL password)<br>

![6.3 Database Identity Settings](img/6.3.1.png)

Step 4: Databases Connections<br>

*   Splunk Web --> Splunk DB Connect --> Configuration --> Databases --> Connections --> New Connection<br>

Settings<br>
__Connection Name__: mysql_local<br>
__Identity__: mysql_user<Br>
__Connection Type__: MySQL<br>
__Host__: localhost<Br>
__Port__: 3306<br>
__Default Database__: world<br>

Permissions<br>
__Application__: Splunk DB Connect<br>
__Sharing__: Global<Br>

*   Click on <img align="center"  src="img/save.png">

![6.3 Database Connection Settings](img/6.3.2.png)

<a class="jump_target" name="6.4"></a>

### 6.4 How to Run dbxquery Command

Splunk DB Connect provides the *dbxquery* command for executing SQL statements and stored procedures within Splunk Enterprise searches and dashboards. You can use SQL explorer to edit your query or write the *dbxquery* based on the syntax below.<br>

Step 1: Create dbxquery<br>

*   Splunk Web --> Splunk DB Connect --> Data Lab --> SQL Explorer<br>

__Connection__: mysql_local<br>
__Catalog__: world<Br>
__Table__: countrylanguage<br>

Click __“Open in Search__”<Br>

![6.4 Dbxquery](img/6.4.1.png)

Step 2: Process Data Further<br>

*   To demo data processing further, calculate popular languages in the world.<br>

:mag_right: Run splunk search [__Time range__: ALL]<br>
```SQL
| dbxquery query="SELECT * FROM `world`.`countrylanguage`" connection="mysql_local | top Language"
```

:bar_chart: __Save As Report__:<br>
```Ruby
Title: "World Popular Languages - MySQL"
Permissions: "All Apps"
```
<a class="jump_target" name="6.5"></a>

### 6.5 How to Use DB Inputs

Step 1: Create a New Splunk Index<br>

*   Settings --> Indexes --> New Index --> Change the following settings:<br>
    __Index Name__: mysqldata<br>
    __Max Size of Entire Index__: 500 MBA<br>

Step 2: Configure DB Inputs<br>

*   Splunk Web --> Splunk DB Connect --> Data Lab --> Inputs --> New Input<br>
set SQL Query<br>
__Connection__: mysql_local<br>
__Catalog__: world<br>
__SQL Editor__:
SELECT * FROM \`world.city\` WHERE ID > ? ORDER BY ID ASC<br>
__Input Type__: Rising<br>
__Rising Column__: ID<br>
__Checkpoint Value__: 0<br>
__Timestamp__: Current Index Time<br>
Click:Execute SQL (make sure you can preview data before you move to next step)<br>

![6.5 SQL Query Settings](img/6.5.1.png)

Set Properties<br>
__Name__: mysql_cities<br>
__Application__: Search & Reporting<br>
__Max Row to Retrieve__: 10000<br>
__Fetch Size__: <blank><br>
__Execution Frequency__: 3600<br>
__Source Type__: mysql<br>
__Index__: mysqldata<br>

Finish<br>

Step 3: Validate DB Inputs<br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=mysqldata
```
You should be able to see the event data from city table.<br>

![6.5 Validate DB Inputs](img/6.5.2.png)

:bulb: Extra Step For Debugging:

*   If you cannot find any event results from the above search, go to:
    Splunk Web --> Splunk DB Connect --> Health --> DB Connect Input Health
*   If you see FAILED inputs, here is a potential fix:
    Splunk Web --> Settings --> Data inputs --> HTTP Event Collector --> Global Settings (top right corner) --> HTTP Port Number: 9088
*   Since Splunk HTTP Event Collector (HEC) default port 8088 is being used by Hadoop ResourceManager, we need to assign another port for HEC.

<a class="jump_target" name="6.6"></a>

### 6.6 How to Use DB Lookup

:bulb: Splunk __*collect*__ command adds the results of a search to a summary index that you specify. You must create the summary index before you invoke the __*collect*__ command.

Step 1: Populate the “summary” index

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
| dbxquery query="SELECT * FROM `world`.`city` " connection="mysql_local" |table ID|collect
```

Step 2: View the current fields under summary index

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=summary
```

:warning: Currently, there is only “ID” field from the original world table, “CountryCode”, “Name” and “Population” fields are not included.<br>

![Report](img/6.6.1.png)

Step 3: Create Lookup<br>

*   Splunk Web --> Splunk DB Connect --> Data Lab --> Lookups --> New Lookup<br>

Set Reference Search<br>
Index=summary<br>

Set Lookup SQL<br>
__Connection__ : mysql_local<br>
__Catalog__ : world<br>
__Table__ : city<br>

Field Mapping<br>
__Search Fields Mapping__ : ID (Match) ID<br>

__Lookup Fields__ :<br>
Population (AS) City_Population<br>
CountryCode (AS) Country_Code<br>
Name (AS) City_Name<br>

![Report](img/6.6.2.png)

Set Properties<br>
__Name__: MySQL_city_lookup<br>
__Application__: Search & Reporting<br>

Finish/Complete<br>
You can see the generated dbxlookup command under Summary now<br>

![Report](img/6.6.3.png)

Step 4: Enrich the indexed events under summary Index by running lookup against remote database<br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index="summary" | dbxlookup lookup=MySQL_city_lookup | table ID Country_Code City_Name City_Population | sort - City_Population
```

*   Validate the enriched table:<br>

![Report](img/6.6.4.png)

:bar_chart: __Save As Report__: <br>
```Ruby
Title: "World City Population DB Lookup - MySQL"
Permissions: "All Apps"
```

<a class="jump_target" name="7."></a>

![red-line.png](img/red-line.png)
## 7\. How to Process Data from Kafka on Splunk

<a class="jump_target" name="7.1"></a>

### 7.1 Description

This lab will enable you to consume messages from Kafka into a Splunk Indexer, and you should be able to create a report based on Kafka data.<br>

<a class="jump_target" name="7.2"></a>

### 7.2 Start, Configure and Populate Kafka Server

:bulb: If you pre-started ZooKeeper and Kafka, you can skip right into Creating a Topic or Populating an existing Topic sections<br>

Step 1: Start ZooKeeper Server<br>

*   Kafka uses Zookeeper, so you need to first start a Zookeeper server if not running. You can use the convenience script packaged with kafka to get a quick-and-dirty single-node ZooKeeper instance.<br>
```Ruby
/etc/init.d/zookeeper start
[Not recommended: /opt/kafka_2.11-1.0.0/bin/zookeeper-server-start.sh config/zookeeper.properties]
```

Step 2: Start Kafka Server<br>

```Ruby
/etc/init.d/kafka start
[Not recommended:  /opt/kafka_2.11-1.0.0/bin/kafka-server-start.sh config/server.properties]
```

Step 3: Create a Topic<br>

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic splunkkafka
```
To view the topics that we have created, we can run the list topic command:<br>

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --list --zookeeper localhost:2181
```

Step 4: Send Some Messages<br>

*   Kafka comes with a command line client that will take input from a file or standard input and send it out as messages to the Kafka cluster. By default, each line will be sent as a separate message.<br>
```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-console-producer.sh --broker-list localhost:9092 --topic splunkkafka
```
\>\> This is splunkkafka message 1<br>
\>\> This is splunkkafka message 2<br>

Step 5: Start a Consumer<br>

*   Kafka also has a command line consumer that will dump out messages to standard output.<br>
```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic splunkkafka --from-beginning
```

\>This is splunkkafka message 1<br>
\>This is splunkkafka message 2<br>

*   Note: If you have each of the above commands running in a different terminal then you should now be able to type messages into the producer terminal and see them appear in the consumer terminal. The final layout should be similar to:<br>

![7.2.1.png](img/7.2.1.png)

<a class="jump_target" name="7.3"></a>

### 7.3 How to Use Splunk Add-on for Kafka

Step 1: Download and Install Splunk Add-on for Kafka

*   In this container, we have downloaded and installed this add-on, you can download the add-on from [here](https://splunkbase.splunk.com/app/2935/).<br>
*   From your docker host, change directory to the folder where you store your .tgz file, then run the following command:<br>
```Ruby
docker cp splunk-add-on-for-kafka_110.tgz DF01:/tmp
```
Login into container and run:<br>
```Ruby
tar -xvzf /tmp/splunk-add-on-for-kafka_110.tgz -C /opt/splunk/etc/apps
```

Step 2: Create a New Index<br>

*   Splunk Web --> Indexes --> New Index --> Change the following settings:<br>
   __Index Name__: kafkadata<br>
   __Max Size of Entire Index__: 500 MB<br>

Step 3: Configure the Add-on<br>

*   Splunk Web --> Apps (Manage Apps) --> Splunk Add-on Kafka --> Set up<br>

Add Kafka Cluster<br>
   __Kafka Cluster__: FavoriteKafkaCluster<br>
   __Kafka Brokers__: localhost:9092<br>
   __Topic Whitelist__: splunkkafka<br>
   __Partition Offset__: Earliest<br>
   __Index__: kafkadata<br>
   Click on <img align="center"  src="img/save.png">

![7.3 Kafka Cluster Settings](img/7.3.1.png)

   Add Forwarder<br>
   __Forwarder Name__: LocalHF<br>
   __Heavy Forwarder hostname and Port__: localhost:8089<br>
   __Heavy Forwarder Username__: admin<br>
   __Heavy Forwarder Password__: splunk123<br>
   Click on <img align="center"  src="img/save.png">

![7.3 Forwarder Settings](img/7.3.2.png)

![7.3 Overview of Splunk Add-on Kafka Settings](img/7.3.3.png)

*   You can also view these settings using CLI under the following path:<br>
```Ruby
cd /opt/splunk/etc/apps/Splunk_TA_kafka/local
vi kafka_credentials.conf
vi kafka_forwarder_credentials.conf
```

:link: Additional info for Splunk_TA_kafka, please refer to:<br>
   [http://docs.splunk.com/Documentation/AddOns/released/Kafka/Configuremodularinputs](http://docs.splunk.com/Documentation/AddOns/released/Kafka/Configuremodularinputs)<br>

Step 4: Search Kafka Data <br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=kafkadata sourcetype="kafka:topicEvent"
```

![7.3 Search Kafka Data on Splunk](img/7.3.4.png)

<a class="jump_target" name="7.4"></a>

### 7.4 How to Use Splunk HEC with Kafka

Step 1: Create Splunk HEC Data Input<br>

*   Splunk Web --> Settings --> Data Input --> HTTP Event Collector --> Global Settings --> Change the following settings:<br>

__All Token__: Enabled<br>
   __Default Source Type__: access_combined<br>
   __Default Index__ = kafkadata<br>
   __Default Output Group__ = None<br>
   __HTTP Port Number__: 9088<br>

*   Splunk Web --> Settings --> Data Input --> HTTP Event Collector --> New Token --> Change the following settings:<br>

Select Source<br>
   __Name__: kafka_hec_token<br>

Input Settings<br>
   __Source type__: Automatic<br>
   __Select Allowed Indexes__: kafkadata<br>
   __Default Index__: kafkadata<br>

Click on <img align="center"  src="img/review.png"><br>

![HTTP Event Collector Token Settings](img/7.4.1.png)

Click on <img align="center"  src="img/sumbit.png">

Note down the Token Value (For example: 6F6A1A06-4C52-4208-BD50-9A32885518D6)<br>

![7.4 Token Value](img/7.4.2.png)

Step 2: Create Topic and Start Producer/Consumer<br>

*   Start ZooKeeper Server<br>
```Ruby
/etc/init.d/zookeeper start
[Not recommended: /opt/kafka_2.11-1.0.0/bin/zookeeper-server-start.sh config/zookeeper.properties]
```
*   Start Kafka Server<br>
```Ruby
/etc/init.d/kafka start
[Not recommended:  /opt/kafka_2.11-1.0.0/bin/kafka-server-start.sh config/server.properties]
```

*   Create a Topic<br>
```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic kafka_hec
```

To view the topics that we have created, we can run the list topic command:<br>

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --list --zookeeper localhost:2181
```

*   Send Some Messages<br>
```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-console-producer.sh --broker-list localhost:9092 --topic kafka_hec
```
```Ruby
>> This is kafka_hec message 1
>> This is kafka_hec message 2
>> This is kafka_hec message 3
```
Step 3: Configure Kafka Connect (__beta product replacing kafa add-on__)<br>

```Ruby
mkdir -p /opt/kafka_2.11-1.0.0/splunk_kafka_connect
```

*   Copy Splunk Kafka Connect to the container. From your docker host run:<br>
```Ruby
docker cp kafka-connect-splunk.tar.gz DF01:/tmp/
```
*   Untar the kafka-connect-splunk.tar.gz package and navigate to splunk_kafka_connect directory<br>

Login into the container and run:<br>
```Ruby
tar -xvzf /tmp/kafka-connect-splunk.tar.gz -C /op/kafka_2.11-1.0.0/splunk_kafka_connect
```

*   Adjust values for __bootstrap.servers__ and __plugin.path__ inside config/connect-distributed-quickstart.properties to fit your environment. Default values should work for experimentation<br>

*   Start Kafka Connect<br>
```Ruby
cd /opt/splunk/etc/apps/splunk_kafka_connect
./bin/connect-distributed.sh config/connect-distributed-quickstart.properties
```
*   Run the following command to create connector tasks. Adjust topics , tasks.max , indexes , sources , sourcetypes and hec settings to fit your deployment<br>
* To POST a new settings based on our Splunk HEC token and port you can use this example:<br>
<br>

curl localhost:8083/connectors -X POST -H "Content-Type: application/json" -d '{ "name": "kafka-connect-splunk", "config": { "connector.class": "com.splunk.kafka.connect.SplunkSinkConnector", "tasks.max": "3", "topics": "kafka_hec", "splunk.sourcetypes": "access_combined", "splunk.hec.uri": "http://localhost:9088", "splunk.hec.token": "47191d09-af13-4de8-a086-c9dd34bdd7bb", "splunk.hec.raw": "false", "splunk.hec.ack.enabled": "false", "splunk.hec.ssl.validate.certs": "false", "splunk.hec.max.batch.size": "3", "splunk.hec.threads": "3", "splunk.hec.track.data": "false" } }'<br>
<br>

![](img/7.4.3.0.png)

For example, if __splunk.hec.max.batch.size__ is __3__ and we have __7__ messages in the producer, then we will only be able to see __6__ messages on Splunk. Only when the number of messages in the producer is equal or greater than __9__, we will be able to view the 7th message on Splunk.<br>

![](img/7.4.3.1.png)

Note: For mass message input, please refer to the HA section of the documentation<br>

Step 4: Validate Kafka HEC Input on Splunk<Br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=kafkadata sourcetype=access_combined
```
![](img/7.4.4.png)

<a class="jump_target" name="8."></a>

![red-line.png](img/red-line.png)
## 8\. How to Process Data from Nifi on Splunk

<a class="jump_target" name="8.1"></a>

### 8.1 Description

This lab we will demonstrate two use cases:<br>

1.  The first use case will enable you to consume messages from Apache Nifi with the ability to manipulate the messages before consuming them into Splunk indexer. In this section, we will have sample web access combined data with different status codes. Events with unsuccessful status codes will be sent to Splunk through HTTP Event Collector; others will be sent to Splunk through TCP Protocol.<br>

2.  The second use case will demonstrate how to use Apache Nifi to extract data from Splunk (REST API) to populate data into external platforms, such as Hadoop, Databases, etc. In this specific case, we extract data from Splunk to populate data into Kafka. We will be able to see the extracted data on our Kafka consumer on Terminal.<br>

:link: Additional info on NIFI can be found here: [https://nifi.apache.org/docs/nifi-docs/html/getting-started.html](https://nifi.apache.org/docs/nifi-docs/html/getting-started.html)

<a class="jump_target" name="8.2"></a>

### 8.2 How to Configure Splunk for Nifi

Step 1: Create a New Splunk Index<br>

*   Splunkweb --> Settings --> Indexes --> New Index<br>
Change the following settings:<br>
__Index Name__: nifidata<br>
__Max Size of Entire Index__: 500 MB<br>

Step 2: Index TCP Data<br>

*   Splunkweb --> Settings --> Data Inputs --> TCP --> New<br>
Change the following settings:<br>
   Select Source<br>
   TCP<Br>
   Port: 9997<br>

   Input Settings<br>
   __Sourcetype__: web access_combined<br>
   __App Context__: Search & Reporting<br>
   __Method__: DNS<br>
   __Index__: nifidata<br>

 Review<br>

![TCP Data Input Review](img/8.2.1.png)

Done<br>

Step 3: Index HTTP Event Collector Data<br>

*   Splunkweb --> Settings --> Data Inputs --> HTTP Event Collector --> New Token<br>
Change the following settings:<br>
   Select Source<br>
   __Name__: nifi_hec<br>

   Input Settings<br>
   __Sourcetype__: Automatic<br>
   __Select Allowed Indexes__: nifidata<br>
   __Default Index__: nifidata<br>

   Review<br>

   ![HEC Data Input Review](img/8.2.2.png)<br>

Click on <img align="center"  src="img/sumbit.png"><br>

   :bulb: Note down the HEC Token Value (We will use it inside Nifi)<br>

<a class="jump_target" name="8.3"></a>

### 8.3 Start Nifi UI


Step 1: Pre-configuration<br>
```Ruby
vi /opt/nifi-1.4.0/bin/nifi-env.sh
vi /opt/nifi-1.4.0/conf/nifi.properties
change settings: nifi.web.http.port=9090
```
:bulb: Note: Nifi default port 8080 is already taken, so we assign port 9090 to Nifi.<br>
```Ruby
/etc/init.d/nifi start
[Not recommended: /opt/nifi-1.4.0/bin/nifi.sh]
```
Step 2: Browse to Nifi UI [http://localhost:9090/nifi/](http://localhost:9090/nifi/)<br>


Step 3: Import an Existing Template<br>

*   From Operate Palette (on the left), click Upload Template icon. Then Select Template “Splunk_HEC_TCP_RESTQuery.xml” from local computer (in this case).<br>
*   Drag the “Templates” window to the middle of the Canvas, Choose Template “Splunk_HEC_TCP_RESTQuery” (in this case).<br>

![8.3 Upload and Drag the Template](img/8.3.1.png)

*   Zoom in to see the details.<br>

![8.3 Zoom in for Details](img/8.3.2.png)

<a class="jump_target" name="8.4"></a>

### 8.4 How to Configure Nifi Processors for Use Case – Manipulating Data before Consuming into Splunk

On Nifi UI, the processors should be configured as follows:<br>

*   __TailFile__<br>
   Right Click TailFile Processor --> Configure --> Properties<br>
   File(s) to Tail: /opt/nifi-1.4.0/splunk_sample_data/access1.log<br>
   Note: This is the path where we store the TailFile in our container file system.<br>

*   __SplitText__<br>
   Right Click SplitText Processor --> Configure --> Properties<br>
   Line Split Count: 1<br>
   Note: This processor will split each line into a single event.<br>

*   __ExtractText__<br>
   Right Click ExtractText Processor --> Configure --> Properties<br>
   Status 3xx-5xx: .*?["][ ]([3,4,5][0-9][0-9])[ ] <br>
   Note: This processor will separate the events into 2 streams according to their status code. For events with status code matching the Regular Expression .*?["][ ]([3,4,5][0-9][0-9])[ ], they will be sent to the matched queue processor, otherwise will be sent to unmatched queue processor.<br>

*  __PutSplunk TCP Status 2xx__<br>
   Right Click PutSplunk TCP Status 2xx Processor --> Configure -->Properties<br>
   Hostname: localhost<br>
   Port: 9997 (Splunk TCP Port)<br>
   Protocol: TCP<br>
   Note: All the event data with status code 2xx from ExtractText Processor will be sent to Splunk using TCP Protocol<br>

*   __Splunk HEC Status 3xx-5xx__<br>
   Right Click Splunk HEC Status 3xx-5xx Processor --> Configure --> Properties<br>
   HTTP Method: POST Remote URL: [http://localhost:9088/services/collector/raw?sourcetype=access_combined](http://localhost:9088/services/collector/raw?sourcetype=access_combined)<br>
   Authorization: Splunk {Token Value} (from 8.2 Step 3)<br>
   X-Splunk-Request-Channel: {App specific UUID used by HEC -- generate your own using 'uuidgen' in Linux}<br>
   Note: Splunk HTTP Port is configured to be 9088 and all HTTP input from this port will have a defined sourcetype of access_combined.<br>

<a class="jump_target" name="8.5"></a>

### 8.5 How to Validate input from Nifi

Step 1: Start (right click each processor --> Start) the following processors IN ORDER:

*   TailFile --> SplitText --> ExtractText --> PutSplunk TCP Status 2xx --> Splunk HEC Status 3xx-5xx


*   :bulb: Wait for a few seconds before starting the next one and *pay attention to the byte change under Read/Write row.*<br>
*   By default, the TailFile processor only run once to process the data in "access1.log". If you want to re-test the nifi processors, please STOP TailFile processor first, then right click TailFile processor --> Configure --> Properties --> change the “File(s) to Tail” to “/opt/nifi-1.4.0/splunk_sample_data/access2.log” or vice versa. We have the same data in both file “access1.log” and “access2.log” for your testing. You can easily switch between these two files.<br>

![8.5 Start Nifi Processors](img/8.5.1.png)

Step 2: Validate input on Splunk

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=nifidata
```
This is an overview of all data from Nifi. We can notice there are 2 sources.<br>

![8.5 Overview of All Data from Nifi](img/8.5.2.png)

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=nifidata status=2*
```
We can notice there is only 1 source now. All the events with status code 2xx come from source = tcp:9997<br>

![8.5 Nifi Data with Status Code 2xx](img/8.5.3.png)

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=nifidata NOT status=2*
```
We can notice there is only 1 source now. All the events with status code 3xx – 5xx come from source = http:nifi_hec.<br>

![8.5 Nifi Data with Status Code 3xx-5xx](img/8.5.4.png)

Step 3: Create a Splunk Report

:mag_right: Run splunk search [__Time range__: ALL. __Visualization__: Bar Chart]<br>
```Ruby
index="nifidata" source="http:nifi_hec" | top limit=10 status
```
:bar_chart: __Save As Report__: <br>
```Ruby
Title: "Top Errors Status Code - Nifi"
Permissions: "All Apps"
```
![8.5 Top Nifi Status Code Report](img/8.5.5.png)

<a class="jump_target" name="8.6"></a>

### 8.6 How to Configure Nifi Processors for Use Case – Extract Data from Splunk (REST API) to Populate Data into External Platforms

On Nifi UI<br>

*  __GetSplunk__<Br>

*   __PublishKafka__<br>

<a class="jump_target" name="8.7"></a>

### 8.7 How to Validate input from Nifi

Step 1: Start ZooKeeper/Kafka Server, Create Topic, Start Consumer on Terminal<br>

*   Start ZooKeeper Server<br>
```Ruby
/etc/init.d/zookeeper start
```

*   Start Kafka Server<br>

```Ruby
/etc/init.d/kafka start
```
*   Create a Topic

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic splunknifi
```
To view the topics that we have created, we can run the list topic command:<br>

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --list --zookeeper localhost:2181
```

*   Start a Consumer<br>

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic splunknifi --from-beginning
```

Step 2: Start (right click earch processor --> Start) the following processors:<br>
    GetSplunk --> PublishKafka<br>

Step 3: View the data output on Kafka Consumer (Terminal on the bottom right below)<br>

![8.7 Final Layout of Terminals](img/8.7.1.png)

*   Note: The consumer should keep running until we kill it explicitly using “Control-C”. It is highly recommended to stop it shortly after to examine the data.<br>

<a class="jump_target" name="9."></a>

![red-line.png](img/red-line.png)
## 9\. Overview

<a class="jump_target" name="9.1"></a>

### 9.1 Report Overview

*   So far, we have created reports from data from Hadoop, MySQL, Nifi, and Splunk itself (index=splunkaccesscombine). We can view them under Splunk Web --> Reports.<br>

![9.1 Report Overview](img/9.1.1.png)

<a class="jump_target" name="9.2"></a>

### 9.2 Dashboard Overview

*   Now we can create a dashboard from all the reports we have created (please make sure Hadoop servers and MySQL server are ACTIVE):<br>
Splunk Web --> Dashboards --> Create New Dashboards --> “Splunk Data Fabric Integration Sandbox Demo” --> + A Panel --> New from Report:<br>

1.  Top 5 Status Type – Splunk (Data from Splunk)
2.  Top 5 Status Type Archive – Hadoop Data Roll (Data from Hadoop Data Roll)
3.  Top 10 Customer City – Hadoop (Data from Hadoop)
4.  World Popular Languages – MySQL (Data from MySQL)
5.  Top Errors Status Code - Nifi (Data from Nifi)

![9.2 Dashboard Overview](img/9.2.1.png)

![red-line.png](img/red-line.png)
.END OF DOCUMENT



http://www.splunk.com<br>
# Last update: ver:[v1.0-12-gcf1bf45
]
$Format:%ci$ ($Format:%h$)
<div class="main">

![logo.png](img/logo.png)®
# Splunk Data Fabric Integration Sandbox Tutorial

![red-line.png](img/red-line.png)
<a class="jump_target" name="1.">
## 1\. Introduction
In an effort to assist our customers to integrate Splunk with Hadoop, MySQL RDBMS, Kafka, Nifi and other software components, we developed Splunk Data Fabric Integration Sandbox virtual environment. The purpose of the Sandbox is to correlate the components that make up the Splunk data fabric embrace initiative process. The practitioners can now immediately try and experience the power of a Splunk integration with different external software components like Hadoop, MySQL RDBMS, Kafka, and Nifi, with the ability to search, visualize and analyze the pre-populated data. There is no hassle of setting them up separately!<br>

[![IMAGE ALT TEXT HERE](http://img.youtube.com/vi/YOUTUBE_VIDEO_ID_HERE/0.jpg)](http://www.youtube.com/watch?v=YOUTUBE_VIDEO_ID_HERE)

<a class="jump_target" name="1.1"></a>

### 1.1 Prerequisites

*   Install Docker according to your operating system instructions.<br>
*   Follow instructions on this GitHub repo to expand the size of docker storage.<br>
*   Datasets Used: pre-loaded tutorial datasets.<br>
*   In this tutorial, the sandbox is to be installed on Docker container without GUI (graphical user interface).<br>
*   Docker build image uses Debian Jessie.<br>
*   By default the container is binded to *docker-host's* (laptop) loopback address 127.0.0.1<br>
*   Inside the container, many services are using *container's* loopback address.<br>
*   Password required for all process in this tutorial is preset to be “splunk123” for the root user.<br>

<a class="jump_target" name="1.2"></a>

### 1.2 Outline

*   Pre-Configuration<br>
*   Process data from Hadoop on Splunk<br>
*   Process data from MySQL RDMBS on Splunk<br>
*   Process data from Kafka on Splunk<br>
*   Process data from Nifi on Splunk<br>

<a class="jump_target" name="1.3"></a>

### 1.3 :hand: Very Important Note

__*All sample data already loaded into the container according to the following tutorial steps. For practice or customization purpose, you are welcome to follow the steps and change the variables accordingly with your datasets.*__<br>

__*Through out this document there are references to stopping /starting services. There are two methods to accomplish this task. Either using the native commands (ex: /opt/hadoop-2.9.0/sbin/start-dfs.sh) or using custom init.d scripts created for this container under /etc/init.d/ (ex: /etc/init.d/hadoop start). Startup scripts under /etc/init.d add additional functionality you may (or may not) need! Here is the difference:*__ <br>
*1. In case of /etc/init.d/hadoop, this init.d script it will automatically start yarn*<Br>
*2. In case of /etc/init.d/kafka, this init.d script will automatically start zookeeper*<br>
*3. If this is the first startup; init.d script will force importing the sample dataset for this particular service.*<br>
*4. Init.d scripts will sync the status of the service with supervisord (process 1).*<br>
*5. Init.d scripts are used by supervisord to detect the status of the service.*<br>
*6. Init.d scripts will refuse to start the service if the passed ENV variable (during docker run) is set to "NO" (ex: MYSQL=NO, will prevent mysqld from starting).*<br>

<a class="jump_target" name="2."></a>

![red-line.png](img/red-line.png)
## 2\. Pre-Configuration Setup

<a class="jump_target" name="2.1"></a>

### 2.1 Login into container

Step 1: Download and Install on your host operating system<br>
:link: Linux: https://docs.docker.com/engine/installation/linux/docker-ce/ubuntu/<br>
:link: OSX: https://docs.docker.com/docker-for-mac/install/<br>
:link: Data Fabric Integration project: [https://github.com/mhassan2/datafabric_splunk](datafabric_splunk)<br>

*   Click on Docker --> Preferences --> Advanced<br>

![docker-preferences.png](img/docker-preferences.png)<br>

*   Allocate all available  CPU and memory to docker<br>

![2.1.2.png](img/2.1.2.png)<br>


*   Pull the image and run the container (~5 minutes for the first pull):<br>
```go
docker run -d --name=DF01 --hostname=DF01 -p 2122:22 -p 8000:8000  -p 8088:8088 -p 9090:9090 -p 50070:50070 -p 8042:8042 -p 19888:19888 -e NIFI="NO" -e KAFKA="NO" -e ZK="NO" splunknbox/splunk_datafabric
```
*   At this point you should see "Status: Downloaded newer image for splunknbox/splunk_datafabric:latest" message once you are done.<br>

*   Explanation of ports used in docker run command:<br>
    Splunk port: 8000<br>
    Hadoop Yarn port: 8088<br>
    Hadoop HDFS port: 50070<br>
    Nifi port: 9090<br>
    <div class="command">To prevent a service from staring set one or more evironmental variables to "NO":</div>
    (example: docker run ....  -e MYSQL=NO .... )<br>
    NIFI<br>
    KAFA<br>
    HDFS<br>
    MYSQL<br>
    ZK<br>

:hand: If you enable all services (by omitting all ENV VARs in docker run) and this is your first run, please allow 45 seconds for all services to start and load the datasets. Subsequent starts are immediate.<br>

*   Login into the container using native docker command (preferred):<br>
```Go
docker exec -ti DF01 /bin/bash
```
*   Alternatively you can also login into the container using ssh (on port 2122)
):<br>
```Ruby
ssh -p 2122 root@localhost
password: (enter splunk123)
```

:link: Docker reference commands: [https://docs.docker.com/engine/reference/commandline/docker/](https://docs.docker.com/engine/reference/commandline/docker/)<br>



| Action | Example |
|--------|--------|
| Stop container: | docker stop DF01|
|Start container: | docker start DF01|
|Delete container: | docker rm -f DF01|
|Delete image: | docker rmi splunknbox/splunk_datafabric|
|List all containers: | docker ps –a|
|List all images: | docker images|
|Copy files:      | docker cp myfile.txt  DF01:/tmp|
<br>

:no_entry: _PLEASE DO NOT DISABLE SSH. Even though docker best practices is not to install sshd, however, Hadoop uses rsync (sshd) to communicate with the nodes. It is recommended that you use Docker native commands to login or copy files to the container. So instead of "ssh -p 2122 root@localhost use" use "docker exec -ti DF01:/bin/bash". Instead of using "scp" use "docker cp" command._ <br>

<a class="jump_target" name="2.2"></a>


### 2.2 How to Start / Stop Splunk

*   Start Splunk
```vim
/etc/init.d/splunk start    [Not recommended: /opt/splunk/bin/splunk start]
```
*   Stop Splunk
``` vim
/etc/init.d/splunk stop     [Not recommended: /opt/splunk/bin/splunk start]
```
*   Check Splunk Status
```vim
/etc/init/d/splunk status    [Not recommended: /opt/splunk/bin/splunk status]
```

*   Browse Splunk Web interface: [http://localhost:8000/](http://localhost:8000/)<br>
    Username: admin<br>
    Password: splunk123<br>

:warning: When splunkd starts you will see this message “The Splunk web interface is at http://DF01:8000”. Please be aware that DF01 hostname is only visible inside the container. To access Splunk Web from your host machine (i.e. laptop) use: http://localhost:8000 <br>

<a class="jump_target" name="3."></a>

![red-line.png](img/red-line.png)
## 3\. How to Process Data from Hadoop on Splunk

<a class="jump_target" name="3.1"></a>

### 3.1 Description

This lab will enable you to configure *Splunk Analytics for Hadoop* with Yarn. At the end of this section, you should be able to create a report running MapReduce Job.<br>

<a class="jump_target" name="3.2"></a>

### 3.2 How to start / stop Hadoop

Hadoop Distributed File System (HDFS):<br>

*   Start NameNode daemon and DataNode daemon<br>
```ruby
/etc/init.d/hadoop start    [Not recommended: /opt/hadoop-2.9.0/sbin/start-dfs.sh]
```
*   Stop NameNode daemon and DataNode daemon<br>
```ruby
/etc/init.d/hadoop stop    [Not recommended: /opt/hadoop-2.9.0/sbin/stop-dfs.sh]
```
*   Browse the web interface for the NameNode: [http://localhost:50070/](http://localhost:50070/)<br>

YARN:<br>

*   Start ResourceManager daemon and NodeManager daemon<br>
```ruby
/etc/init.d/yarn start  [Not recommended: /opt/hadoop-2.9.0/sbin/start-yarn.sh]
```
*   Stop ResourceManager daemon and NodeManager daemon<br>
```ruby
/etc/init.d/yarn stop  [Not recommended: /opt/hadoop-2.9.0/sbin/stop-yarn.sh]
```
*   Browse the web interface for the ResourceManager: [http://localhost:8088/cluster](http://localhost:8088/cluster)<br>

<a class="jump_target" name="3.3"></a>

### 3.3 How to Load Data into HDFS

:warning: As mention in Section 1.3, the data in this tutorial have been loaded in HDFS already, which means the following steps have been implemented. You can change the variables accordingly with your own data sets to follow the steps (after you Login into the container).<br>

```ruby
docker exec DF01 /bin/bash    OR  ssh -p 2122 root@localhost
```

Step 1: Install Data (Hunkdata.json.gz) on the container<br>
```Ruby
wget -O /tmp/Hunkdata.json.gz http://www.splunk.com/web_assets/hunk/Hunkdata.json.gz
```

Step 2: Put the data set into HDFS using hadoop __-put__ command:<br>
```ruby
/opt/hadoop/bin/hdfs dfs -mkdir -p /user/root/data/
/opt/hadoop-2.9.0/bin/hdfs dfs -put /tmp/Hunkdata.json.gz /user/root/data
/opt/hadoop-2.9.0/bin/hdfs dfs -chmod -R 777 /user
/opt/hadoop-2.9.0/bin/hadoop fs -chown -R splunk:splunk hdfs://localhost:8020/user/
```
:link: hdfs dfs <args> is a synonym for Hadoop fs <args> if HDFS is being used. For more Hadoop File System (FS) shell commands, please refer to:
[https://hadoop.apache.org/docs/r2.9.0/hadoop-project-dist/hadoop-common/FileSystemShell.html#ls](https://hadoop.apache.org/docs/r2.9.0/hadoop-project-dist/hadoop-common/FileSystemShell.html#ls)<br>

Step 3: Confirm the data in the file system<br>

*   Option 1 -From the container run:<br>
```ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -ls /user/root/data
```
![3.3 Hadoop File Structure](img/3.3.1.png)

*   Option 2 -Using NameNode Web Interface [http://localhost:50070/](http://localhost:50070)<br>
Utilities (drop-down menu) --> Browse the file system --> user --> root --> data --> Hunkdata.json.gz<br>

:bulb: Extra Step For Debugging:<br>

*   If you encounter errors like *“Cannot delete xxx (file) Name node is in safe mode.”* when trying to remove directory or file, please run the following command to turn off safe mode.
*   From the container run:<br>
```ruby
/opt/hadoop-2.9.0/bin/hdfs dfsadmin -safemode leave
```
<a class="jump_target" name="3.4"></a>

### 3.4 How to Configure *Splunk Analytics for Hadoop*

Step 1: Collect the setting output of the following variables<br>

*  Find Java Home [should be: __/usr/lib/jvm/oracle-8-oracle__]<br>
```ruby
which java  OR  $echo JAVA_HOME
```

*   Find Hadoop Home [should be __/opt/hadoop-2.9.0__]<br>
```Ruby
echo $HADOOP_HOME
```

*   Find Hadoop (Yarn) Version [should be __2.9.0__]<br>
```Ruby
ls -l /opt/
```

*   Find NameNode File System [should be __hdfs://localhost:8020__]<br>
```Ruby
Browse to ResourceManager Conf file: http://localhost:8088/conf
Look for the value of “fs.defaultFS”
```
*   Find ResourceManager Address [should be __localhost:8032__] <br>
```Ruby
Browse to ResourceManager Conf file: http://localhost:8088/conf
Look for the value of “yarn.resourcemanager.address”
Always replace DF01 with localhost
```

*   Find Resource Scheduler Address [should be __localhost:8030__]<br>
```Ruby
Browse to Yarn ResourceManager Conf file: http://localhost:8088/conf
Look for the value of “yarn.resourcemanager.scheduler.address”
Always replace DF01 with localhost
```

Step 2: Configure Splunk Provider for Hadoop<br>

*   Browse to Splunk Web: [http://localhost:8000/](http://localhost:8000/)<br>
Settings --> Virtual indexes --> Providers --> New Provider<br>

*   Configure the UI based on the above setting output we have collected. We will assign path value “__/user/root/splunkmr__” to HDFS Working Directory as Hadoop’s workspace.<br>

![3.4 Splunk Provider for Hadoop Settings](img/3.4.1.png)

:bulb: For better performance, please change the value of “__vix.env.HADOOP_HEAPSIZE__” from __512__ to __1024__ under “Additional Settings”.<br>

*   Click on <img align="center"  src="img/save.png">

Step 3: Configure Splunk Virtual Index (vidx) for Hadoop<br>

*   Browse to Splunk Web: ([http://localhost:8000/](http://localhost:8000/))<br>
Settings --> Virtual indexes --> Virtual Indexes --> New Virtual Index<br>
*   Create a new Virtual Index called “__orders__”. Point the new Virtual Index to our sample data file (Hunkdata.json.gz) which is under “__/user/root/data__”.<br>

![3.4 Splunk Virtual Index for Hadoop](img/3.4.3.png)

<a class="jump_target" name="3.5"></a>

### 3.5 How to Run a *Splunk Analytics for Hadoop* Search and Validate Effective MapReduce Jobs

Step 1: Run a *Splunk Analytics for Hadoop* Search<br>

:mag_right: Run splunk search [__Time range__: ALL]<br>
```Ruby
index=orders
```
We will be able to see all the field/value pairs.<br>

Step 2: Run a Search requiring MapReduce Job<br>

*   To validate that we are running MapReduce jobs we need to meet the following two requirements:
    1.  A search including Splunk Transforming Commands, such as “__stats__” or “__top__”, etc.
    2.  Under “smart mode”

:mag_right: Run a MapReduce Job search [__Time range__: ALL. __Visualization__: Pie Chart. __Mode__: Smart]:<br>
```Ruby
index=orders| top limit=10 "customer.city"
```
:bar_chart: __Save As Report__:<br>
```Ruby
Title: "Top 10 Customer City - Hadoop"
Permissions: "All Apps"
```

Error Workaround If you encounter the following error "*Name Node is in Safe Mode*":<br>

![3.5 Possible Error when Running MapReduce Job](img/3.5.1.png)

*   Please run the following command to turn off safe mode.<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfsadmin -safemode leave
```
*   Re-run the Splunk search<br>

Step 3: Validate Effective MapReduce Jobs (or debug other issues)<br>

*   Option 1: On Splunk Web, look for a green check mark in front of the total number of events under the search bar<br>

![3.5 MapReduce Job Validation on Splunk Web](img/3.5.2.png)

*   Option 2: On Splunk Web, Job (drop-down menu) Inspect Job search.log look for “job.name=SPLK_”
*   Option 3: On ResourceManager Web ([http://localhost:8088/cluster](http://localhost:8088/cluster))<br>
Cluster --> FINISHED --> job starts with “SPLK_” --> FinalStatus -->
SUCCEEDED<br>

<a class="jump_target" name="3.6"></a>

### 3.6 How to Examine the Change of File System Structure on HDFS

Step 1: Look at HDFS Working Directory to see what folders it contains<br>

*   Under hadoop_provider, the flag “__HDFS Working Directory__” is set to path value **/user/root/splunkmr** as Hadoop’s workspace, thus we can look under this newly created directory through the following hadoop command:<br>
```Ruby
/opt/thadoop-2.9.0/bin/hdfs dfs -ls /user/root/splunkmr
```
![3.6 HDFS Working Directory](img/3.6.1.png)

dispatch = location of temp results from MR Jobs<br>
packages = location of SplunkD (will be sent to data nodes)<br>
bundles = location of configurations (will be sent to data nodes)<br>

Step 2: Look under Datanode<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -ls /tmp
```

![3.6 Datanode File Structure](img/3.6.2.png)

/tmp/splunk is the location of Splunkd on each datanode<br>
Flag = vix.splunk.home.datanode<br>

Error Workaround: if you encounter other types of Errors while running MapReduce jobs, please try the following steps IN ORDER for potential fix:<br>
```Ruby
/etc/init.d/yarn stop
/etc/init.d/hadoop stop
/etc/init.d/yarn start
/etc/init.d/hadoop start
```
:no_entry: _PLEASE DO NOT POWER OFF the container without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the container (please refer to the following two commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data__.<br>

:bulb: To stop ALL services in the container at the same time (kafka,hdfs, zookeeper, MySQL,splunk...etc):<Br>

```Ruby
supervisorctl stop all
```

<a class="jump_target" name="4."></a>

![red-line.png](img/red-line.png)
## 4\. Hadoop – Best Practice to Improve Performance

<a class="jump_target" name="4.1"></a>

### 4.1 Description

This lab will enable you to measure the performance improvement you gain with Report Acceleration and with extracting time from HDFS. The goal of the date-time extraction before searching is to improve performance by narrowing down the size of data being searched and analyzed.<br>

<a class="jump_target" name="4.2"></a>

### 4.2 How to Extract Time from HDFS

Step 1: Create HDFS Structure with date structure and upload Avro files<br>

We first put two Avro files in HDFS under path: /user/root/data/avro after the following steps:<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -mkdir /user/root/data/avro
/opt/hadoop-2.9.0/bin/hdfs dfs -mkdir /user/root/data/avro/20170731
/opt/hadoop-2.9.0/bin/hdfs dfs -mkdir /user/root/data/avro/20170801
```
After the above steps, the final directory will be like this (run the following command):<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -ls -R /user/root/data/avro
```
![4.2 HDFS File Directory](img/4.2.1.png)

Step 2: Create Virtual Index and configure date extraction<br>

Splunk Web --> Settings --> Virtual indexes --> Virtual Indexes --> New Virtual Index --> Change the following settings:<br>

Name: avrodata<br>
Provider: hadoop_provider<br>

*   Path:<br>
__Path to data in HDFS__:
    ```/user/root/data/avro```<br>
__Recursively process the directory__:
  ```checked```<br>
 __Whitelist__:
``` \.avro$ ```<br>
__Customized timestamp format__:
    ```checked```<br>

*   Time:<br>
    __Time capturing regex__:
    ``` .*?/avro/(\d+)/.* ```<br>
    __Time Format__:
    ```yyyyMMdd```<br>
    __Time Adjustment__:
    ```0 second(s)```<br>
    __Time Range__:
    ```1 day(s)```<br>

*   Click on <img align="center"  src="img/save.png">

![New Virtual Index Settings](img/4.2.2.png)

Step 3: Validate Performance Improvement<br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>

```Ruby
index=avrodata | top limit=20 ip
```
Job --> Inspect Job --> Note down runtime<br>
This search has completed and has returned 20 results by scanning 8,649 events in xx seconds<br>

:mag_right: Run splunk search [__Time range__: since 8/1/17]:<br>
```Ruby
index=avrodata | top limit=20 ip
```

Job --> Inspect Job --> Note down runtime<br>
This search has completed and has returned 20 results by scanning 4,319 events in xx seconds.The second search should run faster and scan fewer events from HDFS.<br>

<a class="jump_target" name="4.3"></a>

### 4.3 How to Enable Report Acceleration

Step 1: Run and Inspect a Search<br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=orders | stats avg(items{}.price) by items{}.category
```
*   Inspect Job: Job (drop-down menu) --> Inspect Job --> Note down runtime<br>
    This search has completed and has returned 5 results by scanning 684,086 events in 84.194 seconds<br>

Step 2: Enable Acceleration<br>
:bar_chart: __Save As Report__<br>
```Ruby
Title: "Average Price by Category"
Accelerate Report: "Check (to enable)"
Summary Range: "All Time"
```

![4.3 Report Acceleration](img/4.3.1.png)

Step 3: Initial Inspection<br>

*   Splunk Web --> Reports --> Average Price by Category --> Open in Search --> Job --> Inspect Job --> Note down runtime<br>
    This search has completed and has returned 5 results by scanning 684,086 events in 60.665 seconds<br>
    Note: At this moment, the report is not accelerated yet. Please just wait for 5 minutes.<br>

Step 4: Re-inspection<br>

*   Splunk Web --> Reports --> Average Price by Category --> Open in Search --> Job --> Inspect Job --> Note down runtime<br>
    This search has completed and has returned 5 results by scanning 684,086 events in 5.735 seconds<br>
    Note: This time, the report should be returned within few seconds.<br>

<a class="jump_target" name="4.4"></a>

### 4.4 Examine the Runtime of Report Acceleration

*   Job Inspector<br>
Job --> Inspect Job --> Check to see whether output comes from __erp.hadoop_provider.cache.bytes__<br>

![4.4 Report Acceleration Job Inspector](img/4.4.1.png)

*   Splunk Web --> Settings --> Report Acceleration Summaries --> (click) Summary ID<br>

![4.4 Report Acceleration Summaries](img/4.4.2.png)

*   Navigate to the HDFS Path “__/user/root/splunkmr/cache__” to examine the file Splunk created and is storing under this directory using command:<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -ls /user/root/splunkmr/cache
```

![4.4 Report Acceleration HDFS Path](img/4.4.3.png)

*   ResourceManager Web ([http://localhost:8088/cluster](http://localhost:8088/cluster)) --> Cluster --> FINISHED<br>
    Look for jobs started with “SPLK_”, which are based on our first two searches. However, any additional search based on Report Acceleration SHOULD NOT generate any NEW jobs.<br>

```Ruby
/etc/init.d/yarn stop
/etc/init.d/hadoop stop
```
:no_entry: _Please DO NOT POWER OFF the container without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the container (please refer to the following 2 commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data_.<br>

<a class="jump_target" name="5."></a>

![red-line.png](img/red-line.png)
## 5\. Hadoop Data Roll – How to Archive Indexed Data from Splunk into HDFS

<a class="jump_target" name="5.1"></a>

### 5.1 Description

This lab will enable you to archive indexed data from Splunk to HDFS to meet your data retention policies without using valuable indexer space. Meanwhile, the archived data will still be searchable, and this section will also show you how to search the archived data.<br>

<a class="jump_target" name="5.2"></a>

### 5.2 How to Load and Index Data into Splunk

Step 1: Copy the Data (accesscombined.json) into the container. From your docker host run:<br>
```Ruby
docker cp accesscombined.json DF01:/tmp
```

Step 2: Create a New Splunk Index<br>

*   Settings --> Indexes --> New Index --> Change the following settings:<br>
    __Index Name__:splunkaccesscombine<Br>
    __Max Size of Entire Index__: 500 MB<br>

Step 3: Index the Raw Data<br>

*   Settings --> Data Inputs --> Files & directories --> New --> Change the following settings:<br>

    Select Source<br>
    __File or Directory__: /tmp/accesscombined.json<br>
    __Switch to__: Index Once<Br>
    __Input Settings Index__: splunkaccesscombine<br>
    Review should look like:<br>

![5.2 Splunkaccesscombine Input Review](img/5.2.1.png)

Step 4: Examine the Indexer<br>

*   Settings --> Indexes --> splunkaccesscombine<br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=splunkaccesscombine
```
:mag_right: Run splunk search [__Time range__: ALL. __Visualization__: Column Chart]:<br>
```Ruby
index=splunkaccesscombine | top limit=5 "result.status_type"
```
:bar_chart: __Save As Report__:<br>
```Ruby
Title: "Top 5 Status Type - Splunk"
Permissions: "All Apps"
```

<a class="jump_target" name="5.3"></a>

### 5.3 How to Archive the indexed “splunkaccesscombine” Data into HDFS

Step 1:<br>

*   Settings --> Virtual Indexes --> Archived Indexes --> New Archived Indexes<br>
Change the following settings:<br>
```Ruby
Splunk Index(es): "splunkaccesscombine"
Archived Index Name Suffix: "_archive"
Destination Provider: "Hadoop_provider"
Destination Path in HDFS: "/user/root/archive/"
Order Than: "1 hour(s)"
Enable Unified Search: "DO NOT SELECT"
```

![5.3 Archived Index Setting](img/5.3.1.png)

Step 2:
*   Settings --> Virtual Indexes --> Select Archived Indexes Tab --> In Max Bandwidth (Provider) Column click on "unlimited" --> Find Archiving Settings section (middle)<br>
Change the following settings:<br>

__Enable Archive Bandwidth Throtting__: Select<br>
__Max Archiving Bandwidth__: 1 Mbit/s<br>

![5.3 Archiving Settings](img/5.3.2.png)

Step 3: Manually Trigger the Archiving Process<br>

Note: Archiving indexed data from Splunk to HDFS requires the bucket to be in the Warm or Cold state. Therefore, we can either wait for one day or restart Splunk.<br>

*   Restart Splunk to force the buckets to change from Hot to Warm: Settings --> Server Control --> Restart Splunk<br>
*   Run archivingbuckets manually in the search bar:<br>
:mag_right: Run splunk search [__Time range__: ALL]<br>
```Ruby
| archivebuckets forcerun=1
```

Please make sure you wait until the search job is finished. It might take a few minutes.<br>

:pencil: Every 60 minutes, the Splunk Archiver App on each indexer should execute the search "__| archivebuckets__”. Manually running this search command “__| archivebuckets forcerun=1__” will trigger bucket copying from the indexer to HDFS. Forcing archiving is similar to this hadoop command:<br>
```Ruby
/opt/hadoop-2.9.0/bin/hdfs dfs -put bucket /user/root/archive
```

![5.3 Manually Trigger the Archiving Process](img/5.3.3.png)

Step 4: Examine the Archived Data<br>

*   Splunk archiver Overview: Settings --> Virtual Indexes --> Archived Indexes --> View Dashboards<br>
    This option directs you to the Splunk Archiver App interface to examine the archiving process.<br>

![5.3 Splunk Archiver Overview](img/5.3.4.png)

*  Browse Hadoop File System: [http://localhost:50070](http://localhost:50070)<br>
Utilities (drop-down menu) --> Browse the file system --> user --> root --> archive --> splunkaccesscombine_archive --> archive_v3 --> splunkaccesscombine --> 5C8557B3-E95C-4FA2-8817-3EF29196C006 --> 1434931200_1433548800 --> 1434240000_1433548800 --> db_1433926501_1433810160_0 --> journal.gz <br>

![5.3 Hadoop File System Overview](img/5.3.5.png)

Step 5: Verify the Archived Data are Searchable<br>

:mag_right: Run splunk search [__Time range__: ALL. __Visualization__: Column Chart]:<br>
```Ruby
index=splunkaccesscombine_archive| top limit=5 "result.status_type"
```
:bar_chart: __Save As Report__: <br>
```ruby
Title: "Top 5 Status Type Archive – Hadoop Data Roll"
Permissions: "All Apps"
```
*   ResourceManager Web ([http://localhost:8088/cluster](http://localhost:8088/cluster)) <br>
Cluster --> FINISHED --> job starts with “SPLK_” --> FinalStatus --> SUCCEEDED
<br>

```Ruby
/etc/init.d/yarn stop
/etc/init.d/hadoop stop
```

<a class="jump_target" name="6."></a>

:no_entry: _Please DO NOT POWER OFF the container without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the container (please refer to the following 2 commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data_. <br>

![red-line.png](img/red-line.png)
## 6\. How to Process Data from MySQL on Splunk

<a class="jump_target" name="6.1"></a>

### 6.1 Description

This lab will enable you to Query MySQL database using Splunk DB Connect. We will configure SQL Explorer (dbxquery), DB Inputs, DB Lookups. In the meanwhile, we should also be able to create a report using data from remote database.<br>

:warning: For working with databases from Splunk, it requires Splunk DB Connect App to help integrate structured data source with Splunk real-time machine data collection. After you’ve downloaded and installed Splunk DB Connect, the first step in the DB Connect setup process is installing a Java Database Connectivity (JDBC) database driver. In this docker container, we have pre-installed and pre-configured both Splunk DB Connect App and MySQL JDBC driver.<br>
*   You can view dbconnect app settings using CLI under the following paths:<br>
```Ruby
ls -l  /opt/splunk/etc/apps/splunk_app_db_connect/local
ls -l /opt/splunk/etc/apps/splunk_app_db_connect/drivers
```
:link: Additional info on deploying and using Splunk DB Connect:
    [http://docs.splunk.com/Documentation/DBX/3.1.0/DeployDBX/Checklist](http://docs.splunk.com/Documentation/DBX/3.1.0/DeployDBX/Checklist)<br>
:link: Additional info on installing database driver:
    [http://docs.splunk.com/Documentation/DBX/latest/DeployDBX/Installdatabasedrivers](http://docs.splunk.com/Documentation/DBX/latest/DeployDBX/Installdatabasedrivers)<br>

<a class="jump_target" name="6.2"></a>

### 6.2 Sample MySQL database

*   The sample MySQL database (world database) comes from the following link:
    [https://dev.mysql.com/doc/index-other.html](https://dev.mysql.com/doc/index-other.html)
*   We have imported the above sample data into MySQL instance on the container. For instructions of loading data into MySQL, please refer to the following link:
    [https://dev.mysql.com/doc/world-setup/en/world-setup-installation.html](https://dev.mysql.com/doc/world-setup/en/world-setup-installation.html)
*   The World Database Schema is as follows:

![6.2 The World Database Schema](img/6.2.1.png)

*   To get familiar with the Sample Data, please run the following commands after login into container:<br>
```perl
/etc/init.d/mysql start
mysql -u root -p
Enter password: splunk123
```
```Ruby
mysql> SHOW databases;
mysql> USE world;
mysql> SHOW tables;
mysql> SELECT * FROM city;
mysql> exit;
```
To stop MySQL server, run<br>

```Ruby
/etc/init.d/mysql stop
```

To check the status of MySQL server, run<br>

```Ruby
/etc/init.d/mysql status
```
<a class="jump_target" name="6.3"></a>

### 6.3 How to Configure Splunk DB Connect for MySQL

*   Start MySQL if not running:<br>
```Ruby
/etc/init.d/mysql start
```
Step 1: General Settings<br>

*   Splunk Web --> Splunk DB Connect --> Configuration --> Settings -->
    General<br>
    __JRE Installation Path(JAVA_HOME)__: /usr/lib/jvm/java-8-oracle<br>

Step 2: Drivers Settings<br>

*   Splunk Web --> Splunk DB Connect --> Configuration --> Settings --> Drivers
    Make sure MySQL driver is Installed (with green check mark).<br>

Step 3: Databases Identities<br>

*   Splunk Web --> Splunk DB Connect --> Configuration --> Databases --> Identities --> New Identity<br>

    __Identity Name__: mysql_user<br>
    __Username__: root (your MySQL username)<br>
    __Password__: splunk123 (your MySQL password)<br>

![6.3 Database Identity Settings](img/6.3.1.png)

Step 4: Databases Connections<br>

*   Splunk Web --> Splunk DB Connect --> Configuration --> Databases --> Connections --> New Connection<br>

Settings<br>
__Connection Name__: mysql_local<br>
__Identity__: mysql_user<Br>
__Connection Type__: MySQL<br>
__Host__: localhost<Br>
__Port__: 3306<br>
__Default Database__: world<br>

Permissions<br>
__Application__: Splunk DB Connect<br>
__Sharing__: Global<Br>

*   Click on <img align="center"  src="img/save.png">

![6.3 Database Connection Settings](img/6.3.2.png)

<a class="jump_target" name="6.4"></a>

### 6.4 How to Run dbxquery Command

Splunk DB Connect provides the *dbxquery* command for executing SQL statements and stored procedures within Splunk Enterprise searches and dashboards. You can use SQL explorer to edit your query or write the *dbxquery* based on the syntax below.<br>

Step 1: Create dbxquery<br>

*   Splunk Web --> Splunk DB Connect --> Data Lab --> SQL Explorer<br>

__Connection__: mysql_local<br>
__Catalog__: world<Br>
__Table__: countrylanguage<br>

Click __“Open in Search__”<Br>

![6.4 Dbxquery](img/6.4.1.png)

Step 2: Process Data Further<br>

*   To demo data processing further, calculate popular languages in the world.<br>

:mag_right: Run splunk search [__Time range__: ALL]<br>
```SQL
| dbxquery query="SELECT * FROM `world`.`countrylanguage`" connection="mysql_local | top Language"
```

:bar_chart: __Save As Report__:<br>
```Ruby
Title: "World Popular Languages - MySQL"
Permissions: "All Apps"
```
<a class="jump_target" name="6.5"></a>

### 6.5 How to Use DB Inputs

Step 1: Create a New Splunk Index<br>

*   Settings --> Indexes --> New Index --> Change the following settings:<br>
    __Index Name__: mysqldata<br>
    __Max Size of Entire Index__: 500 MBA<br>

Step 2: Configure DB Inputs<br>

*   Splunk Web --> Splunk DB Connect --> Data Lab --> Inputs --> New Input<br>
set SQL Query<br>
__Connection__: mysql_local<br>
__Catalog__: world<br>
__SQL Editor__:
SELECT * FROM \`world.city\` WHERE ID > ? ORDER BY ID ASC<br>
__Input Type__: Rising<br>
__Rising Column__: ID<br>
__Checkpoint Value__: 0<br>
__Timestamp__: Current Index Time<br>
Click:Execute SQL (make sure you can preview data before you move to next step)<br>

![6.5 SQL Query Settings](img/6.5.1.png)

Set Properties<br>
__Name__: mysql_cities<br>
__Application__: Search & Reporting<br>
__Max Row to Retrieve__: 10000<br>
__Fetch Size__: <blank><br>
__Execution Frequency__: 3600<br>
__Source Type__: mysql<br>
__Index__: mysqldata<br>

Finish<br>

Step 3: Validate DB Inputs<br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=mysqldata
```
You should be able to see the event data from city table.<br>

![6.5 Validate DB Inputs](img/6.5.2.png)

:bulb: Extra Step For Debugging:

*   If you cannot find any event results from the above search, go to:
    Splunk Web --> Splunk DB Connect --> Health --> DB Connect Input Health
*   If you see FAILED inputs, here is a potential fix:
    Splunk Web --> Settings --> Data inputs --> HTTP Event Collector --> Global Settings (top right corner) --> HTTP Port Number: 9088
*   Since Splunk HTTP Event Collector (HEC) default port 8088 is being used by Hadoop ResourceManager, we need to assign another port for HEC.

<a class="jump_target" name="6.6"></a>

### 6.6 How to Use DB Lookup

:bulb: Splunk __*collect*__ command adds the results of a search to a summary index that you specify. You must create the summary index before you invoke the __*collect*__ command.

Step 1: Populate the “summary” index

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
| dbxquery query="SELECT * FROM `world`.`city` " connection="mysql_local" |table ID|collect
```

Step 2: View the current fields under summary index

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=summary
```

:warning: Currently, there is only “ID” field from the original world table, “CountryCode”, “Name” and “Population” fields are not included.<br>

![Report](img/6.6.1.png)

Step 3: Create Lookup<br>

*   Splunk Web --> Splunk DB Connect --> Data Lab --> Lookups --> New Lookup<br>

Set Reference Search<br>
Index=summary<br>

Set Lookup SQL<br>
__Connection__ : mysql_local<br>
__Catalog__ : world<br>
__Table__ : city<br>

Field Mapping<br>
__Search Fields Mapping__ : ID (Match) ID<br>

__Lookup Fields__ :<br>
Population (AS) City_Population<br>
CountryCode (AS) Country_Code<br>
Name (AS) City_Name<br>

![Report](img/6.6.2.png)

Set Properties<br>
__Name__: MySQL_city_lookup<br>
__Application__: Search & Reporting<br>

Finish/Complete<br>
You can see the generated dbxlookup command under Summary now<br>

![Report](img/6.6.3.png)

Step 4: Enrich the indexed events under summary Index by running lookup against remote database<br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index="summary" | dbxlookup lookup=MySQL_city_lookup | table ID Country_Code City_Name City_Population | sort - City_Population
```

*   Validate the enriched table:<br>

![Report](img/6.6.4.png)

:bar_chart: __Save As Report__: <br>
```Ruby
Title: "World City Population DB Lookup - MySQL"
Permissions: "All Apps"
```

<a class="jump_target" name="7."></a>

![red-line.png](img/red-line.png)
## 7\. How to Process Data from Kafka on Splunk

<a class="jump_target" name="7.1"></a>

### 7.1 Description

This lab will enable you to consume messages from Kafka into a Splunk Indexer, and you should be able to create a report based on Kafka data.<br>

<a class="jump_target" name="7.2"></a>

### 7.2 Start, Configure and Populate Kafka Server

:bulb: If you pre-started ZooKeeper and Kafka, you can skip right into Creating a Topic or Populating an existing Topic sections<br>

Step 1: Start ZooKeeper Server<br>

*   Kafka uses Zookeeper, so you need to first start a Zookeeper server if not running. You can use the convenience script packaged with kafka to get a quick-and-dirty single-node ZooKeeper instance.<br>
```Ruby
/etc/init.d/zookeeper start
[Not recommended: /opt/kafka_2.11-1.0.0/bin/zookeeper-server-start.sh config/zookeeper.properties]
```

Step 2: Start Kafka Server<br>

```Ruby
/etc/init.d/kafka start
[Not recommended:  /opt/kafka_2.11-1.0.0/bin/kafka-server-start.sh config/server.properties]
```

Step 3: Create a Topic<br>

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic splunkkafka
```
To view the topics that we have created, we can run the list topic command:<br>

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --list --zookeeper localhost:2181
```

Step 4: Send Some Messages<br>

*   Kafka comes with a command line client that will take input from a file or standard input and send it out as messages to the Kafka cluster. By default, each line will be sent as a separate message.<br>
```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-console-producer.sh --broker-list localhost:9092 --topic splunkkafka
```
\>\> This is splunkkafka message 1<br>
\>\> This is splunkkafka message 2<br>

Step 5: Start a Consumer<br>

*   Kafka also has a command line consumer that will dump out messages to standard output.<br>
```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic splunkkafka --from-beginning
```

\>This is splunkkafka message 1<br>
\>This is splunkkafka message 2<br>

*   Note: If you have each of the above commands running in a different terminal then you should now be able to type messages into the producer terminal and see them appear in the consumer terminal. The final layout should be similar to:<br>

![7.2.1.png](img/7.2.1.png)

<a class="jump_target" name="7.3"></a>

### 7.3 How to Use Splunk Add-on for Kafka

Step 1: Download and Install Splunk Add-on for Kafka

*   In this container, we have downloaded and installed this add-on, you can download the add-on from [here](https://splunkbase.splunk.com/app/2935/).<br>
*   From your docker host, change directory to the folder where you store your .tgz file, then run the following command:<br>
```Ruby
docker cp splunk-add-on-for-kafka_110.tgz DF01:/tmp
```
Login into container and run:<br>
```Ruby
tar -xvzf /tmp/splunk-add-on-for-kafka_110.tgz -C /opt/splunk/etc/apps
```

Step 2: Create a New Index<br>

*   Splunk Web --> Indexes --> New Index --> Change the following settings:<br>
   __Index Name__: kafkadata<br>
   __Max Size of Entire Index__: 500 MB<br>

Step 3: Configure the Add-on<br>

*   Splunk Web --> Apps (Manage Apps) --> Splunk Add-on Kafka --> Set up<br>

Add Kafka Cluster<br>
   __Kafka Cluster__: FavoriteKafkaCluster<br>
   __Kafka Brokers__: localhost:9092<br>
   __Topic Whitelist__: splunkkafka<br>
   __Partition Offset__: Earliest<br>
   __Index__: kafkadata<br>
   Click on <img align="center"  src="img/save.png">

![7.3 Kafka Cluster Settings](img/7.3.1.png)

   Add Forwarder<br>
   __Forwarder Name__: LocalHF<br>
   __Heavy Forwarder hostname and Port__: localhost:8089<br>
   __Heavy Forwarder Username__: admin<br>
   __Heavy Forwarder Password__: splunk123<br>
   Click on <img align="center"  src="img/save.png">

![7.3 Forwarder Settings](img/7.3.2.png)

![7.3 Overview of Splunk Add-on Kafka Settings](img/7.3.3.png)

*   You can also view these settings using CLI under the following path:<br>
```Ruby
cd /opt/splunk/etc/apps/Splunk_TA_kafka/local
vi kafka_credentials.conf
vi kafka_forwarder_credentials.conf
```

:link: Additional info for Splunk_TA_kafka, please refer to:<br>
   [http://docs.splunk.com/Documentation/AddOns/released/Kafka/Configuremodularinputs](http://docs.splunk.com/Documentation/AddOns/released/Kafka/Configuremodularinputs)<br>

Step 4: Search Kafka Data <br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=kafkadata sourcetype="kafka:topicEvent"
```

![7.3 Search Kafka Data on Splunk](img/7.3.4.png)

<a class="jump_target" name="7.4"></a>

### 7.4 How to Use Splunk HEC with Kafka

Step 1: Create Splunk HEC Data Input<br>

*   Splunk Web --> Settings --> Data Input --> HTTP Event Collector --> Global Settings --> Change the following settings:<br>

__All Token__: Enabled<br>
   __Default Source Type__: access_combined<br>
   __Default Index__ = kafkadata<br>
   __Default Output Group__ = None<br>
   __HTTP Port Number__: 9088<br>

*   Splunk Web --> Settings --> Data Input --> HTTP Event Collector --> New Token --> Change the following settings:<br>

Select Source<br>
   __Name__: kafka_hec_token<br>

Input Settings<br>
   __Source type__: Automatic<br>
   __Select Allowed Indexes__: kafkadata<br>
   __Default Index__: kafkadata<br>

Click on <img align="center"  src="img/review.png"><br>

![HTTP Event Collector Token Settings](img/7.4.1.png)

Click on <img align="center"  src="img/sumbit.png">

Note down the Token Value (For example: 6F6A1A06-4C52-4208-BD50-9A32885518D6)<br>

![7.4 Token Value](img/7.4.2.png)

Step 2: Create Topic and Start Producer/Consumer<br>

*   Start ZooKeeper Server<br>
```Ruby
/etc/init.d/zookeeper start
[Not recommended: /opt/kafka_2.11-1.0.0/bin/zookeeper-server-start.sh config/zookeeper.properties]
```
*   Start Kafka Server<br>
```Ruby
/etc/init.d/kafka start
[Not recommended:  /opt/kafka_2.11-1.0.0/bin/kafka-server-start.sh config/server.properties]
```

*   Create a Topic<br>
```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic kafka_hec
```

To view the topics that we have created, we can run the list topic command:<br>

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --list --zookeeper localhost:2181
```

*   Send Some Messages<br>
```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-console-producer.sh --broker-list localhost:9092 --topic kafka_hec
```
```Ruby
>> This is kafka_hec message 1
>> This is kafka_hec message 2
>> This is kafka_hec message 3
```
Step 3: Configure Kafka Connect (__beta product replacing kafa add-on__)<br>

```Ruby
mkdir -p /opt/kafka_2.11-1.0.0/splunk_kafka_connect
```

*   Copy Splunk Kafka Connect to the container. From your docker host run:<br>
```Ruby
docker cp kafka-connect-splunk.tar.gz DF01:/tmp/
```
*   Untar the kafka-connect-splunk.tar.gz package and navigate to splunk_kafka_connect directory<br>

Login into the container and run:<br>
```Ruby
tar -xvzf /tmp/kafka-connect-splunk.tar.gz -C /op/kafka_2.11-1.0.0/splunk_kafka_connect
```

*   Adjust values for __bootstrap.servers__ and __plugin.path__ inside config/connect-distributed-quickstart.properties to fit your environment. Default values should work for experimentation<br>

*   Start Kafka Connect<br>
```Ruby
cd /opt/splunk/etc/apps/splunk_kafka_connect
./bin/connect-distributed.sh config/connect-distributed-quickstart.properties
```
*   Run the following command to create connector tasks. Adjust topics , tasks.max , indexes , sources , sourcetypes and hec settings to fit your deployment<br>
* To POST a new settings based on our Splunk HEC token and port you can use this example:<br>
<br>

curl localhost:8083/connectors -X POST -H "Content-Type: application/json" -d '{ "name": "kafka-connect-splunk", "config": { "connector.class": "com.splunk.kafka.connect.SplunkSinkConnector", "tasks.max": "3", "topics": "kafka_hec", "splunk.sourcetypes": "access_combined", "splunk.hec.uri": "http://localhost:9088", "splunk.hec.token": "47191d09-af13-4de8-a086-c9dd34bdd7bb", "splunk.hec.raw": "false", "splunk.hec.ack.enabled": "false", "splunk.hec.ssl.validate.certs": "false", "splunk.hec.max.batch.size": "3", "splunk.hec.threads": "3", "splunk.hec.track.data": "false" } }'<br>
<br>

![](img/7.4.3.0.png)

For example, if __splunk.hec.max.batch.size__ is __3__ and we have __7__ messages in the producer, then we will only be able to see __6__ messages on Splunk. Only when the number of messages in the producer is equal or greater than __9__, we will be able to view the 7th message on Splunk.<br>

![](img/7.4.3.1.png)

Note: For mass message input, please refer to the HA section of the documentation<br>

Step 4: Validate Kafka HEC Input on Splunk<Br>

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=kafkadata sourcetype=access_combined
```
![](img/7.4.4.png)

<a class="jump_target" name="8."></a>

![red-line.png](img/red-line.png)
## 8\. How to Process Data from Nifi on Splunk

<a class="jump_target" name="8.1"></a>

### 8.1 Description

This lab we will demonstrate two use cases:<br>

1.  The first use case will enable you to consume messages from Apache Nifi with the ability to manipulate the messages before consuming them into Splunk indexer. In this section, we will have sample web access combined data with different status codes. Events with unsuccessful status codes will be sent to Splunk through HTTP Event Collector; others will be sent to Splunk through TCP Protocol.<br>

2.  The second use case will demonstrate how to use Apache Nifi to extract data from Splunk (REST API) to populate data into external platforms, such as Hadoop, Databases, etc. In this specific case, we extract data from Splunk to populate data into Kafka. We will be able to see the extracted data on our Kafka consumer on Terminal.<br>

:link: Additional info on NIFI can be found here: [https://nifi.apache.org/docs/nifi-docs/html/getting-started.html](https://nifi.apache.org/docs/nifi-docs/html/getting-started.html)

<a class="jump_target" name="8.2"></a>

### 8.2 How to Configure Splunk for Nifi

Step 1: Create a New Splunk Index<br>

*   Splunkweb --> Settings --> Indexes --> New Index<br>
Change the following settings:<br>
__Index Name__: nifidata<br>
__Max Size of Entire Index__: 500 MB<br>

Step 2: Index TCP Data<br>

*   Splunkweb --> Settings --> Data Inputs --> TCP --> New<br>
Change the following settings:<br>
   Select Source<br>
   TCP<Br>
   Port: 9997<br>

   Input Settings<br>
   __Sourcetype__: web access_combined<br>
   __App Context__: Search & Reporting<br>
   __Method__: DNS<br>
   __Index__: nifidata<br>

 Review<br>

![TCP Data Input Review](img/8.2.1.png)

Done<br>

Step 3: Index HTTP Event Collector Data<br>

*   Splunkweb --> Settings --> Data Inputs --> HTTP Event Collector --> New Token<br>
Change the following settings:<br>
   Select Source<br>
   __Name__: nifi_hec<br>

   Input Settings<br>
   __Sourcetype__: Automatic<br>
   __Select Allowed Indexes__: nifidata<br>
   __Default Index__: nifidata<br>

   Review<br>

   ![HEC Data Input Review](img/8.2.2.png)<br>

Click on <img align="center"  src="img/sumbit.png"><br>

   :bulb: Note down the HEC Token Value (We will use it inside Nifi)<br>

<a class="jump_target" name="8.3"></a>

### 8.3 Start Nifi UI


Step 1: Pre-configuration<br>
```Ruby
vi /opt/nifi-1.4.0/bin/nifi-env.sh
vi /opt/nifi-1.4.0/conf/nifi.properties
change settings: nifi.web.http.port=9090
```
:bulb: Note: Nifi default port 8080 is already taken, so we assign port 9090 to Nifi.<br>
```Ruby
/etc/init.d/nifi start
[Not recommended: /opt/nifi-1.4.0/bin/nifi.sh]
```
Step 2: Browse to Nifi UI [http://localhost:9090/nifi/](http://localhost:9090/nifi/)<br>


Step 3: Import an Existing Template<br>

*   From Operate Palette (on the left), click Upload Template icon. Then Select Template “Splunk_HEC_TCP_RESTQuery.xml” from local computer (in this case).<br>
*   Drag the “Templates” window to the middle of the Canvas, Choose Template “Splunk_HEC_TCP_RESTQuery” (in this case).<br>

![8.3 Upload and Drag the Template](img/8.3.1.png)

*   Zoom in to see the details.<br>

![8.3 Zoom in for Details](img/8.3.2.png)

<a class="jump_target" name="8.4"></a>

### 8.4 How to Configure Nifi Processors for Use Case – Manipulating Data before Consuming into Splunk

On Nifi UI, the processors should be configured as follows:<br>

*   __TailFile__<br>
   Right Click TailFile Processor --> Configure --> Properties<br>
   File(s) to Tail: /opt/nifi-1.4.0/splunk_sample_data/access1.log<br>
   Note: This is the path where we store the TailFile in our container file system.<br>

*   __SplitText__<br>
   Right Click SplitText Processor --> Configure --> Properties<br>
   Line Split Count: 1<br>
   Note: This processor will split each line into a single event.<br>

*   __ExtractText__<br>
   Right Click ExtractText Processor --> Configure --> Properties<br>
   Status 3xx-5xx: .*?["][ ]([3,4,5][0-9][0-9])[ ] <br>
   Note: This processor will separate the events into 2 streams according to their status code. For events with status code matching the Regular Expression .*?["][ ]([3,4,5][0-9][0-9])[ ], they will be sent to the matched queue processor, otherwise will be sent to unmatched queue processor.<br>

*  __PutSplunk TCP Status 2xx__<br>
   Right Click PutSplunk TCP Status 2xx Processor --> Configure -->Properties<br>
   Hostname: localhost<br>
   Port: 9997 (Splunk TCP Port)<br>
   Protocol: TCP<br>
   Note: All the event data with status code 2xx from ExtractText Processor will be sent to Splunk using TCP Protocol<br>

*   __Splunk HEC Status 3xx-5xx__<br>
   Right Click Splunk HEC Status 3xx-5xx Processor --> Configure --> Properties<br>
   HTTP Method: POST Remote URL: [http://localhost:9088/services/collector/raw?sourcetype=access_combined](http://localhost:9088/services/collector/raw?sourcetype=access_combined)<br>
   Authorization: Splunk {Token Value} (from 8.2 Step 3)<br>
   X-Splunk-Request-Channel: {App specific UUID used by HEC -- generate your own using 'uuidgen' in Linux}<br>
   Note: Splunk HTTP Port is configured to be 9088 and all HTTP input from this port will have a defined sourcetype of access_combined.<br>

<a class="jump_target" name="8.5"></a>

### 8.5 How to Validate input from Nifi

Step 1: Start (right click each processor --> Start) the following processors IN ORDER:

*   TailFile --> SplitText --> ExtractText --> PutSplunk TCP Status 2xx --> Splunk HEC Status 3xx-5xx


*   :bulb: Wait for a few seconds before starting the next one and *pay attention to the byte change under Read/Write row.*<br>
*   By default, the TailFile processor only run once to process the data in "access1.log". If you want to re-test the nifi processors, please STOP TailFile processor first, then right click TailFile processor --> Configure --> Properties --> change the “File(s) to Tail” to “/opt/nifi-1.4.0/splunk_sample_data/access2.log” or vice versa. We have the same data in both file “access1.log” and “access2.log” for your testing. You can easily switch between these two files.<br>

![8.5 Start Nifi Processors](img/8.5.1.png)

Step 2: Validate input on Splunk

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=nifidata
```
This is an overview of all data from Nifi. We can notice there are 2 sources.<br>

![8.5 Overview of All Data from Nifi](img/8.5.2.png)

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=nifidata status=2*
```
We can notice there is only 1 source now. All the events with status code 2xx come from source = tcp:9997<br>

![8.5 Nifi Data with Status Code 2xx](img/8.5.3.png)

:mag_right: Run splunk search [__Time range__: ALL]:<br>
```Ruby
index=nifidata NOT status=2*
```
We can notice there is only 1 source now. All the events with status code 3xx – 5xx come from source = http:nifi_hec.<br>

![8.5 Nifi Data with Status Code 3xx-5xx](img/8.5.4.png)

Step 3: Create a Splunk Report

:mag_right: Run splunk search [__Time range__: ALL. __Visualization__: Bar Chart]<br>
```Ruby
index="nifidata" source="http:nifi_hec" | top limit=10 status
```
:bar_chart: __Save As Report__: <br>
```Ruby
Title: "Top Errors Status Code - Nifi"
Permissions: "All Apps"
```
![8.5 Top Nifi Status Code Report](img/8.5.5.png)

<a class="jump_target" name="8.6"></a>

### 8.6 How to Configure Nifi Processors for Use Case – Extract Data from Splunk (REST API) to Populate Data into External Platforms

On Nifi UI<br>

*  __GetSplunk__<Br>

*   __PublishKafka__<br>

<a class="jump_target" name="8.7"></a>

### 8.7 How to Validate input from Nifi

Step 1: Start ZooKeeper/Kafka Server, Create Topic, Start Consumer on Terminal<br>

*   Start ZooKeeper Server<br>
```Ruby
/etc/init.d/zookeeper start
```

*   Start Kafka Server<br>

```Ruby
/etc/init.d/kafka start
```
*   Create a Topic

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic splunknifi
```
To view the topics that we have created, we can run the list topic command:<br>

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-topics.sh --list --zookeeper localhost:2181
```

*   Start a Consumer<br>

```Ruby
/opt/kafka_2.11-1.0.0/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic splunknifi --from-beginning
```

Step 2: Start (right click earch processor --> Start) the following processors:<br>
    GetSplunk --> PublishKafka<br>

Step 3: View the data output on Kafka Consumer (Terminal on the bottom right below)<br>

![8.7 Final Layout of Terminals](img/8.7.1.png)

*   Note: The consumer should keep running until we kill it explicitly using “Control-C”. It is highly recommended to stop it shortly after to examine the data.<br>

<a class="jump_target" name="9."></a>

![red-line.png](img/red-line.png)
## 9\. Overview

<a class="jump_target" name="9.1"></a>

### 9.1 Report Overview

*   So far, we have created reports from data from Hadoop, MySQL, Nifi, and Splunk itself (index=splunkaccesscombine). We can view them under Splunk Web --> Reports.<br>

![9.1 Report Overview](img/9.1.1.png)

<a class="jump_target" name="9.2"></a>

### 9.2 Dashboard Overview

*   Now we can create a dashboard from all the reports we have created (please make sure Hadoop servers and MySQL server are ACTIVE):<br>
Splunk Web --> Dashboards --> Create New Dashboards --> “Splunk Data Fabric Integration Sandbox Demo” --> + A Panel --> New from Report:<br>

1.  Top 5 Status Type – Splunk (Data from Splunk)
2.  Top 5 Status Type Archive – Hadoop Data Roll (Data from Hadoop Data Roll)
3.  Top 10 Customer City – Hadoop (Data from Hadoop)
4.  World Popular Languages – MySQL (Data from MySQL)
5.  Top Errors Status Code - Nifi (Data from Nifi)

![9.2 Dashboard Overview](img/9.2.1.png)

![red-line.png](img/red-line.png)
.END OF DOCUMENT
<!---
$Date: Tue Dec 26 00:02:26 CST 2017$
$VERSION
-->
$Date: Tue Dec 26 00:03:56 CST 2017$
$Ver: v1.0-43-g33a61fc$

