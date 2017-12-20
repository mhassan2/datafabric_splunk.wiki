<html>
<head>
	<meta charset="UTF-8"/>
	<link rel="stylesheet" type="text/css" href="stylesheet.css">
</head>
<body>
	<div class="headline">
		<img src="img/logo.png" class="logo">
	</div>
	
	<div class="main">
	<h1>Splunk Data Fabric Integration Sandbox Tutorial</h1>
	
	<h2 id = "table_of_content">Table of Contents</h2>
	<ul class="table_of_contents">
		<li><a href="#1.">1. Introduction</a></li>
		<ol class="table_of_contents">
			<li><a href="#1.1">1.1 Prerequisites</a></li>
			<li><a href="#1.2">1.2 Outline</a></li>
			<li><a href="#1.3">1.3 Note</a></li>
		</ol>
		<li><a href="#2.">2. Pre-Configuration Setup</a></li>
		<ol class="table_of_contents">
			<li><a href="#2.1">2.1 SSH into VM</a></li>
			<li><a href="#2.2">2.2 How to Start / Stop Splunk</a></li>
		</ol>
		<li><a href="#3.">3. How to Process Data from Hadoop on Splunk</a></li>
		<ol class="table_of_contents">
			<li><a href="#3.1">3.1 Description</a></li>
			<li><a href="#3.2">3.2 How to Start / Stop Hadoop</a></li>
			<li><a href="#3.3">3.3 How to Load Data into HDFS</a></li>
			<li><a href="#3.4">3.4 How to Configure Splunk Analytics for Hadoop</a></li>
			<li><a href="#3.5">3.5 How to Run a Splunk Analytics for Hadoop Search and Validate Effective MapReduce Jobs</a></li>
			<li><a href="#3.6">3.6 How to Examine the Change of File System Structure on HDFS</li>
		</ol>

		<li><a href="#4.">4. Hadoop - Best Practice to Improve Performance</a></li>
		<ol class="table_of_contents">
			<li><a href="#4.1">4.1 Description</a></li>
			<li><a href="#4.2">4.2 How to Extract Time from HDFS</a></li>
			<li><a href="#4.3">4.3 How to Enable Report Acceleration</a></li>
			<li><a href="#4.4">4.4 Examine the Runtime of Report Acceleration</a></li>
		</ol>
		<li><a href="#5.">5. Hadoop Data Roll - How to Archive Indexed Data from Splunk into HDFS</a></li>
		<ol class="table_of_contents">
			<li><a href="#5.1">5.1 Description</a></li>
			<li><a href="#5.2">5.2 How to Load and Index Data into Splunk</a></li>
			<li><a href="#5.3">5.3 How to Archive the indexed “splunkaccesscombine” Data into HDFS</a></li>
		</ol>
		<li><a href="#6.">6. How to Process Data from MySQL on Splunk</a></li>
		<ol class="table_of_contents">
			<li><a href="#6.1">6.1 Description</a></li>
			<li><a href="#6.2">6.2 Sample MySQL database</a></li>
			<li><a href="#6.3">6.3 How to Configure Splunk DB Connect for MySQL</a></li>
			<li><a href="#6.4">6.4 How to Run dbxquery Command</a></li>
			<li><a href="#6.5">6.5 How to Use DB Inputs</a></li>
			<li><a href="#6.6">6.6 How to Use DB Lookup</li>
		</ol>
		<li><a href="#7.">7. How to Process Data from Kafka on Splunk</a></li>
		<ol class="table_of_contents">
			<li><a href="#7.1">7.1 Description</a></li>
			<li><a href="#7.2">7.2 Start, Configure and Populate Kafka Server</a></li>
			<li><a href="#7.3">7.3 How to Use Splunk Add-on for Kafka</a></li>
			<li><a href="#7.4">7.4 How to Use Splunk HEC with Kafka</a></li>
		</ol>
		<li><a href="#8.">8. How to Process Data from Nifi on Splunk</a></li>
		<ol class="table_of_contents">
			<li><a href="#8.1">8.1 Description</a></li>
			<li><a href="#8.2">8.2 How to Configure Splunk for Nifi</a></li>
			<li><a href="#8.3">8.3 Start Nifi UI</a></li>
			<li><a href="#8.4">8.4 How to Configure Nifi Processors for Use Case – Manipulating Data before Consuming into Splunk</a></li>
			<li><a href="#8.5">8.5 How to Validate input from Nifi</a></li>
			<li><a href="#8.6">8.6 How to Configure Nifi Processors for Use Case – Extract Data from Splunk (REST API) to Populate Data into External Platforms</li>
			<li><a href="#8.7">8.7 How to Validate input from Nifi</li>
		</ol>
		<li><a href="#9.">9. Overview</a></li>
		<ol class="table_of_contents">
			<li><a href="#9.1">9.1 Report Overview</a></li>
			<li><a href="#9.2">9.2 Dashboard Overview</a></li>
		</ol>
	</ul>

	<a class="jump_target" name="1."></a>
	<h2>1. Introduction</h2>
		<p>In an effort to assist our customers to integrate Splunk with Hadoop, RDBMS, Kafka, Nifi and other software components, we developed Splunk Data Fabric Integration Sandbox virtual environment. The purpose of the Sandbox is to correlate the components that make up the Splunk data fabric embrace initiative process. The practitioners can now immediately try and experience the power of a Splunk integration with different external software components like Hadoop, RDBMS, Kafka and Nifi, with the ability to search, visualize and analyze the pre-populated data. There is no hassle of setting them up separately!</p>

	<a class="jump_target" name="1.1"></a>
	<h3>1.1 Prerequisites</h3>
		<ul>
			<li>Downloaded and Installed Splunk Data Fabric Integration Sandbox.</li>
			<li>Data Set Used: pre-loaded tutorial data sets.</li>
			<li>In this tutorial, the sandbox is to be installed on Docker container virtual machine (VM) without GUI (graphical user interface), getting connected remotely using SSH.</li>
			<li>The operating system of this VM is CentOS Linux 7.</li>
			<li>The IP address of this VM is configured to be “127.0.0.1” and password required for all process in this tutorial is preset to be “splunk123” for root user.</li>
		</ul>

	<a class="jump_target" name="1.2"></a>
	<h3>1.2 Outline</h3>
		<ul>
			<li>Pre-Configuration</li>
			<li>Process data from Hadoop on Splunk</li>
			<li>Process data from RDBMS on Splunk</li>
			<li>Process data from Kafka on Splunk</li>
			<li>Process data from Nifi on Splunk</li>
		</ul>

	<a class="jump_target" name="1.3"></a>
	<h3>1.3 Note</h3>
		<p>All the sample data <strong>have been loaded</strong> into the VM in this tutorial according to the following tutorial steps. For practice or customization purpose, you are welcome to follow the steps and <strong>change the variables</strong> accordingly with your own data sets.</p>


	<a class="jump_target" name="2."></a>
	<h2>2. Pre-Configuration Setup</h2>

	<a class="jump_target" name="2.1"></a>	
	<h3>2.1 SSH into VM </h3>
		<p><strong> Step 1: </strong>Download and Install <a href="https://store.docker.com/">Docker</a> on your host operating system</p>
		<ul>
			<li>Select the Docker Image</li>
			<img src="img/2.1.1.png" alt="2.1 Docker Icon">
			<li>Click Docker --> Preferences --> Advanced to modify the CPU and Memory used by the container as below:</li>
			<img src="img/2.1.2.png" alt="2.1 Docker Advanced Settings" style="width:300px;height:400px;">
		</ul>
			
		<p><strong> Step 2: </strong>Download and Install Splunk Data Fabric Integration Sandbox</p>
		<ul>
			<li>Open a terminal on your <strong>host machine</strong>, To download the image and run the container type the below command (~10 minutes to download and run):</li>
            <div class="command"><strong>docker run -d --name=DF01 --hostname=DF01 -p 2122:22 -p 8000:8000 -p 8088:8088 -p 9090:9090 -p 50070:50070 -p 8042:8042 -p 19888:19888 -e NIFI="NO" -e KAFKA="NO" -e ZK="NO" splunknbox/splunk_datafabric</strong></div>
            <li>That process takes around 10 minutes and you should see "Status: Downloaded newer image for splunknbox/splunk_datafabric:latest" once you are done</li>
            <li>Explanation of the docker run command:
			<div class="command">Splunk port:<strong>   8000</strong></div>
			<div class="command">Hadoop Yarn port:<strong> 8088</strong></div>
			<div class="command">Hadoop HDFS port:<strong>   50070</strong></div>
			<div class="command">Nifi port:<strong>    9090</strong></div>
			<div class="command">To prevent a service from staring set the var to "NO":<strong>      -e NIFI="NO" -e KAFKA="NO" -e ZK="NO"</strong></div>
        	</li>

			<li>open a terminal and SSH into the VM:</li>
            <div class="command"><strong>$ ssh root@127.0.0.1 -p 2122</strong></div>
            <div class="command"><strong>password: (enter splunk123)</strong></div>
			<li>Or Open a terminal on your host machine, Log into the VM:
            <div class="command"><strong>docker exec -ti DF01 /bin/bash</strong></div>
            </li>
            </li>
        </ul>
        <ul>
        	<li>common docker commands:
			<div class="command">stop container:<strong>   docker stop DF01</strong></div>
			<div class="command">start container:<strong> docker start DF01</strong></div>
			<div class="command">delete container:<strong>   docker rm -f DF01</strong></div>
			<div class="command">see all images:<strong>    docker images</strong></div>
			<div class="command">delete image:<strong>      docker rmi splunknbox/splunk_datafabric</strong></div>
			<div class="command">see all containers:<strong> docker ps –a</strong></div>
        	</li>
        </ul>
	</p>

	<a class="jump_target" name="2.2"></a>	
	<h3>2.2 How to Start / Stop Splunk</h3>
	<ul>
		<li>Start Splunk</li>
		<strong>Option 1: </strong>
		<div class="command">[root@localhost ~]# /opt/splunk/bin/splunk start</div>
		<strong>Option 2: </strong>
		<div class="command">[root@localhost bin]# cd /opt/splunk/bin</div>
		<div class="command">[root@localhost bin]# ./splunk start</div>
		<li>Check Splunk Status</li>
		<div class="command">[root@localhost bin]# ./splunk status</div>
		<li>Stop Splunk</li>
		<div class="command">[root@localhost bin]# ./splunk stop</div>
		<li>Browse Splunk Web interface: <a href="http://localhost:8000/">http://localhost:8000/</a></li>
		<div class="command">Username: admin</div>
		<div class="command">Password: splunk123</div>
		<p><strong>Note: </strong>Even though it says “The Splunk web interface is at http://DF01:8000” after you start Splunkd, that IP address is for accessing Splunk Web inside the VM. To access Splunk Web on host machine browser, please use <a href="http://localhost:8000/">http://localhost:8000/</a>.</p>
	</ul>

	<a class="jump_target" name="3."></a>
    <h2>3. How to Process Data from Hadoop on Splunk</h2>

	<a class="jump_target" name="3.1"></a>	   	
    <h3>3.1 Description</h3>
    	<p>This section will enable you to configure Splunk Analytics for Hadoop with Yarn. At the end of this section, you should be able to create a report running MapReduce Job.</p>

    <a class="jump_target" name="3.2"></a>		
    <h3>3.2 How to start / stop Hadoop</h3>
    	<strong>Hadoop Distributed File System</strong>
    	<ul>
    		<li>Start NameNode daemon and DataNode daemon
    		<div class="command">[root@localhost bin]# cd /opt/hadoop-2.9.0</div>
    		<div class="command">[root@localhost hadoop-2.9.0]# sbin/start-dfs.sh</div>
    		</li>
    		<li>Stop NameNode daemon and DataNode daemon
    		<div class="command">[root@localhost hadoop-2.9.0]# sbin/stop-dfs.sh</div>
    		</li>
    		<li>Browse the web interface for the NameNode: <a href="http://localhost:50070/">http://localhost:50070/</a></li>
    	</ul>
    	<strong>YARN</strong>
    	<ul>
    		<li>Start ResourceManager daemon and NodeManager daemon
    		<div class="command">[root@localhost hadoop-2.9.0]# sbin/start-yarn.sh</div>
    		</li>
    		<li>Stop ResourceManager daemon and NodeManager daemon
    		<div class="command">[root@localhost hadoop-2.9.0]# sbin/stop-yarn.sh</div>
    		</li>
    		<li>Browse the web interface for the ResourceManager: <a href="http://localhost:8088/cluster">http://localhost:8088/cluster</a></li>
    	</ul>

	<a class="jump_target" name="3.3"></a>	
    <h3>3.3 How to Load Data into HDFS</h3>
    	<p><strong>Note: </strong>As mention in Section 1.3, the data in this tutorial have been loaded in HDFS already, which means the following steps have been implemented. You can change the variables accordingly with your own data sets to follow the steps.</p>
    	<p><strong>Step 1: </strong>Copy the Data (Hunkdata.json.gz) into the VM</p>
    	<ul>
    		<li>Open another terminal on your host machine, change directory to the folder where you store your sample data, then run the following command:
    		<div class="command">$ scp Hunkdata.json.gz root@localhost:/opt</div>
    		</li>
    	</ul>
    	<p><strong>Step 2: </strong>Put the data set into HDFS using the -put command:</p>
    	<ul>
    		<li class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -put /opt/Hunkdata.json.gz /user/root/data
    		</li>
    		<p><strong>Note: </strong>hdfs dfs &ltargs&gt is a synonym for Hadoop fs &ltargs&gt if HDFS is being used. For more Hadoop File System (FS) shell commands, please refer to:<br> 
    		<a href="https://hadoop.apache.org/docs/r2.9.0/hadoop-project-dist/hadoop-common/FileSystemShell.html#ls">https://hadoop.apache.org/docs/r2.9.0/hadoop-project-dist/hadoop-common/FileSystemShell.html#ls</a></p>
    	</ul>
    	<p><strong>Step 3: </strong>Confirm the data in the file system</p>
    	<ul>
    		<li><strong>Option 1</strong> -Use Terminal<br>
    		<div class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -ls /user/root/data</div>
    		<img src="img/3.3.1.png" alt="3.3 Hadoop File Structure" style="width:700px;height:60px;">
    		</li>
    		<li><strong>Option 2</strong> -Use NameNode Web Interface<br>
    		<div><a href="http://localhost:50070/">http://localhost:50070/</a> --> Utilities (drop-down menu) --> Browse the file system --> user --> root --> data --> Hunkdata.json.gz</div>
    		</li>
    	</ul>
    	<strong>Extra Step: </strong>
    	<ul>
    		<li>If you encounter errors like “Cannot delete xxx (file) Name node is in safe mode.” when trying to remove directory or file, please run the following command to turn off safe mode.</li>
			<li>open a terminal and SSH into the VM:</li>
            <div class="command"><strong>$ ssh root@127.0.0.1 -p 2122</strong></div>
            <div class="command"><strong>password: (enter splunk123)</strong></div>
    		<div class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfsadmin -safemode leave</div>
    	</ul>

	<a class="jump_target" name="3.4"></a>	
    <h3>3.4 How to Configure Splunk Analytics for Hadoop</h3>
    	<p><strong>Step 1: </strong>Collect the setting output of the following variables</p>
    	<ul>
    		<li>Java Home
    		<div class="command">[root@localhost]# which java</div>
    		<div>Output: /usr/bin/java</div>
    		</li>
    		<li>Hadoop Home
    		<div>Output: /opt/hadoop-2.9.0</div>
    		</li>
    		<li>Hadoop Version
    		<div>Output: Hadoop 2.9.0 (Yarn)</div>
    		</li>
    		<li>NameNode Port Value (File System)
    		<div>Browse to ResourceManager Conf file <a href="http://localhost:8088/conf">http://localhost:8088/conf</a> and look for the value of “fs.defaultFS”
			<div>Output: hdfs://localhost:8020</div>
			</li>
			<li>Yarn Resource Manager Address
			<div>Browse to ResourceManager Conf file <a href="http://localhost:8088/conf">http://localhost:8088/conf</a> and look for the value of “yarn.resourcemanager.address”</div>
			<div>Output: DF01:8032</div>
			</li>
			<li>Yarn Resource Manager Scheduler Address
			<div>Browse to ResourceManager Conf file <a href="http://localhost:8088/conf">http://localhost:8088/conf</a> and look for the value of “yarn.resourcemanager.scheduler.address”</div>
			<div>Output: DF01:8030</div>
			</li>
		</ul>
		<p><strong>Step 2: </strong>Configure Splunk Provider for Hadoop</p>
		<ul>
			<li>Start Splunk (refer to Section 2.2) --> Browse to Splunk Web (<a href="http://localhost:8000/">http://localhost:8000/</a>) --> Settings --> Virtual indexes -->  Providers --> New Provider</li>
			<li>Then we can configure it based on the above setting output we have collected. We will assign path value “/user/root/splunkmr” to HDFS Working Directory as Hadoop’s workspace.
			<img src=img/3.4.1.png alt="3.4 Splunk Provider for Hadoop Settings" style="width:350px;height:650px;">
			<p><strong>Note: </strong>For better performance, please change the value of “vix.env.HADOOP_HEAPSIZE” from 512 to 1024 under “Additional Settings”.</p>
			<img src=img/3.4.2.png alt="3.4 Splunk Provider for Hadoop Settings">
			</li>
			<li>Then save.</li>
		</ul>
		<p><strong>Step 3: </strong>Configure Splunk Virtual Index for Hadoop</p>
		<ul>
			<li>Start Splunk (refer to Section 2.2) --> Browse to Splunk Web (<a href="http://localhost:8000/">http://localhost:8000/</a>) --> Settings --> Virtual indexes -->  Virtual Indexes --> New Virtual Index</li>
			<li>Create a new Virtual Index called “orders”. Point the new Virtual Index to our sample data file (Hunkdata.json.gz) which is under “/user/root/data”.</li>
			<img src=img/3.4.3.png alt="3.4 Splunk Virtual Index for Hadoop">
		</ul>

	<a class="jump_target" name="3.5"></a>	
    <h3>3.5 How to Run a Splunk Analytics for Hadoop Search and Validate Effective MapReduce Jobs</h3>
    	<p><strong>Step 1: </strong>Run a Splunk Analytics for Hadoop Search</p>
    	<ul>
    		<li>Enter “index = orders” and choose “All time” in the time range picker, then click Search. We will be able to see all the field/value pairs.</li>
    	</ul>
    	<p><strong>Step 2: </strong>Run a Search requiring MapReduce Job</p>
    	<ul>
    		<li>To validate that we are running MapReduce jobs we need to meet the following two requirements:
	    		<ol class="numbered">
	    			<li>A search including Splunk Transforming Commands, such as “stats” or “top”, etc.</li>
	    			<li>Under “smart mode”</li>
	    		</ol>
	    		<div>Run a MapReduce Job: 
		    		<ol class="numbered">
		    		<li>index=orders| top limit=10 "customer.city"</li>
		    		<li>Visualization: Pie Chart</li>
	    			</ol>
	    		</div>
	    		<div>Save As Report: 
		    		<ol class="numbered">
		    		<li>Title: Top 10 Customer City - Hadoop </li>
		    		<li>Permissions: All Apps</li>
	    			</ol>
	    		</div>	    		
    		</li>
    	</ul>
    	<p><strong>Error Workaround </strong>If you encounter the following error <strong>Name Node is in Safe Mode</strong>:</p>
    	<ul>
    		<img src=img/3.5.1.png alt="3.5 Possible Error when Running MapReduce Job">
    		<li>Please run the following command to turn off safe mode.</li>
			<li>open a terminal and SSH into the VM:</li>
            <div class="command"><strong>$ ssh root@127.0.0.1 -p 2122</strong></div>
            <div class="command"><strong>password: (enter splunk123)</strong></div>
    		<div class="command"><strong>[root@localhost hadoop-2.9.0]# bin/hdfs dfsadmin -safemode leave</strong></div>
    		<li>Re-run the Splunk search</li>
    	</ul>
    	<p><strong>Step 3: </strong>Validate Effective MapReduce Jobs (or debug other issues)</p>
    	<ul>
    		<li>Option 1: On Splunk Web, look for a green check mark in front of the total number of events under the search bar</li>
    		<img  src=img/3.5.2.png alt="3.5 MapReduce Job Validation on Splunk Web">
    		<li>Option 2: On Splunk Web, Job (drop-down menu)  Inspect Job  search.log  look for “job.name=SPLK_”</li>
    		<li>Option 3: On ResourceManager Web (<a href="http://localhost:8088/cluster">http://localhost:8088/cluster</a>), Cluster --> FINISHED --> job starts with “SPLK_” --> FinalStatus --> SUCCEEDED</li>
    	</ul>

	<a class="jump_target" name="3.6"></a>	
    <h3>3.6 How to Examine the Change of File System Structure on HDFS</h3>
    	<p><strong>Step 1: </strong>Look under HDFS Working Directory to see what folders it contains</p>
    	<ul>
    		<li>Under hadoop_provider, the flag “HDFS Working Directory” is set to path value “/user/root/splunkmr” as Hadoop’s workspace, thus we can look under this newly created directory through the following command:</li>
			<div class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -ls /user/root/splunkmr</div>
			<img src=img/3.6.1.png alt="3.6 HDFS Working Directory">
			<div>dispatch = location of temp results from MR Jobs</div>
			<div>packages = location of SplunkD (will be sent to data nodes)</div>
			<div>bundles = location of configurations (will be sent to data nodes)</div>
    	</ul>
    	<p><strong>Step 2: </strong>Look under Datanode</p>
    	<ul>
			<li class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -ls /tmp</li>
			<img src=img/3.6.2.png alt="3.6 Datanode File Structure">
			<div>/tmp/splunk is the location of Splunkd on each datanode</div>
			<div>Flag = vix.splunk.home.datanode</div>
    	</ul>
		<p><strong>Error Workaround: </strong>if you encounter other types of Errors while running MapReduce jobs, please try the following steps <strong>IN ORDER</strong> for potential fix:</p>
		<ul>
			<li class="command">[root@localhost hadoop-2.9.0]# sbin/stop-yarn.sh</li>
			<li class="command">[root@localhost hadoop-2.9.0]# sbin/stop-dfs.sh</li>
			<li class="command">[root@localhost hadoop-2.9.0]# sbin/start-dfs.sh</li>
			<li class="command">[root@localhost hadoop-2.9.0]# sbin/start.yarn.sh</li>	
		</ul>		
		<p><strong>Note: </strong>Please DO NOT POWER OFF the VM without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the VM (please refer to the following 2 commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data.</p>
		<ul>
			<li class="command">[root@localhost hadoop-2.9.0]# sbin/stop-yarn.sh</li>
			<li class="command">[root@localhost hadoop-2.9.0]# sbin/stop-dfs.sh</li>
		</ul>

	<a class="jump_target" name="4."></a>
    	<h2>4. Hadoop – Best Practice to Improve Performance</h2>
    
    <a class="jump_target" name="4.1"></a>		
    <h3>4.1 Description</h3>
    	<p>This section will enable you to measure the performance improvement you gain with Report Acceleration and with extracting time from HDFS. The goal of the date-time extraction before searching is to improve performance by narrowing down the size of data being searched and analyzed.</p>
    
    <a class="jump_target" name="4.2"></a>	
    <h3>4.2 How to Extract Time from HDFS</h3>
    	<p><strong>Step 1: </strong>Create HDFS Structure with date structure and upload Avro files</p>
    	<p>We first put two Avro files in HDFS under path: /user/root/data/avro after the following steps:</p>
    	<ul>
			<li class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -mkdir /user/root/data/avro</li>
			<li class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -mkdir /user/root/data/avro/20170731</li>
			<li class="command">[root@localhost hadoop-2.9.0]# bin hdfs dfs -mkdir /user/root/data/avro/20170801</li>
		</ul>
		<p>After the above steps, the final directory will be like this (run the following command):</p>
		<ul>
			<li class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -ls -R /user/root/data/avro</li>
			<img src=img/4.2.1.png alt="4.2 HDFS File Directory">
		</ul>
		<p><strong>Step 2: </strong>Create Virtual Index and configure date extraction</p>
		<p>Splunk Web --> Settings --> Virtual indexes --> Virtual Indexes --> New Virtual Index --> Change the following settings:</p>
		<ul>
			<p> <div>Name: avrodata</div>
				<div>Provider: hadoop_provider</div>
			</p>
			<li>Path
				<div>Path to data in HDFS: /user/root/data/avro</div>
				<div>Recursively process the directory: checked</div>
				<div>Whitelist: \.avro$</div>
				<div>Customized timestamp format: checked</div>
			</li>
			<li>Time
				<div>Time capturing regex: .*?/avro/(\d+)/.*</div>
				<div>Time Format: yyyyMMdd</div>
				<div>Time Adjustment: 0 second(s)</div>
				<div>Time Range: 1 day(s)</div>
			</li>
			<li>Save</li>
			<img src="img/4.2.2.png" alt="New Virtual Index Settings">
		</ul>	
		<p><strong>Step 3: </strong>Validate Performance Improvement</p>	
		<ul>
			<li>Run Search: index=avrodata | top limit=20 ip <br>
				&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;&nbsp;Time range picker: All time
				<p> <div>Job --> Inspect Job --> Note down runtime</div>
       				<div>This search has completed and has returned 20 results by scanning 8,649 events in xx seconds</div>
       			</p>
       		</li>
       		<li>Run Search: index=avrodata | top limit=20 ip <br>
				&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;&nbsp;Time range picker: Since 8/1/17
				<p> <div>Job --> Inspect Job --> Note down runtime</div>
       				<div>This search has completed and has returned 20 results by scanning 4,319 events in xx seconds</div>
       			</p>
       			<p><strong>Note: </strong>The second search should run faster and scan fewer events from HDFS.</p>
       		</li>
       	</ul>

    <a class="jump_target" name="4.3"></a>
    <h3>4.3 How to Enable Report Acceleration</h3>
       	<p><strong>Step 1: </strong>Run and Inspect a Search</p>
       	<ul>
       		<li>Run Search: index=orders | stats avg(items{}.price) by items{}.category<br>
       			&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;&nbsp;Time range picker: All time
       		</li>
       		<li>Inspect Job: Job (drop-down menu) --> Inspect Job --> Note down runtime<br>
       		    This search has completed and has returned 5 results by scanning 684,086 events in 84.194 seconds
       		</li>
       	</ul>
       	<p><strong>Step 2: </strong>Enable Acceleration</p>
       	<ul>
       		<li>Save As --> Report --> Average Price by Category --> Acceleration<br>
       			Accelerate Report: Check<br>
       			Summary Range: All Time
       		</li>
       		<img src=img/4.3.1.png alt="4.3 Report Acceleration">
       	</ul>
       	<p><strong>Step 3: </strong>Initial Inspection</p>
       	<ul>
       		<li>Splunk Web --> Reports --> Average Price by Category --> Open in Search --> Job --> Inspect Job --> Note  
            down runtime<br>
            This search has completed and has returned 5 results by scanning 684,086 events in <strong>60.665</strong> seconds<br>
            <strong>Note: </strong>At this moment, the report is not accelerated yet. Please just wait for 5 minutes.
            </li>
        </ul>
        <p><strong>Step 4: </strong>Re-inspection</p>
        <ul>
        	<li>Splunk Web --> Reports --> Average Price by Category --> Open in Search --> Job --> Inspect Job --> Note  
            down runtime<br>
            This search has completed and has returned 5 results by scanning 684,086 events in <strong>5.735</strong> seconds<br>
            <strong>Note: </strong>This time, the report should be returned within few seconds.
            </li>
        </ul>

    <a class="jump_target" name="4.4"></a>
    <h3>4.4 Examine the Runtime of Report Acceleration</h3>
        <ul>
        	<li>Job Inspector<br>
        	Job --> Inspect Job --> Check to see whether output comes from erp.hadoop_provider.cache.bytes
        	</li>
        	<img src="img/4.4.1.png" alt="4.4 Report Acceleration Job Inspector" style="width:700px;height:400px;">
        	<li>Splunk Web --> Settings --> Report Acceleration Summaries --> (click) Summary ID</li>
        	<img src="img/4.4.2.png" alt="4.4 Report Acceleration Summaries">
        	<li>Navigate to the HDFS Path “/user/root/splunkmr/cache” to examine the file Splunk created and is storing under this directory using command:</li>
        	<div class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -ls /user/root/splunkmr/cache</div>
     		<img src="img/4.4.3.png" alt="4.4 Report Acceleration HDFS Path"> 
     		<li>ResourceManager Web (<a href="http://localhost:8088/cluster">http://localhost:8088/cluster</a>) --> Cluster --> FINISHED<br>
     		Look for jobs started with “SPLK_”, which are based on our first two searches. However, any additional search based on Report Acceleration SHOULD NOT generate any NEW jobs.
     		</li>   
     	</ul>  
     	<p><strong>Note: </strong>Please DO NOT POWER OFF the VM without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the VM (please refer to the following 2 commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data.</p>
		<ul>
			<li class="command">[root@localhost hadoop-2.9.0]# sbin/stop-yarn.sh</li>
			<li class="command">[root@localhost hadoop-2.9.0]# sbin/stop-dfs.sh</li>
		</ul>

	<a class="jump_target" name="5."></a>
    <h2>5. Hadoop Data Roll – How to Archive Indexed Data from Splunk into HDFS</h2> 
    
    <a class="jump_target" name="5.1"></a>	
    <h3>5.1 Description</h3>
    	<p>This section will enable you to archive indexed data from Splunk to HDFS to meet your data retention policies without using valuable indexer space. Meanwhile, the archived data will still be searchable and this section will also show you how to search the archived data.</p>

    <a class="jump_target" name="5.2"></a>
    <h3>5.2 How to Load and Index Data into Splunk</h3>
    	<p><strong>Step 1: </strong>Copy the Data (accesscombined.json) into the VM</p>
    	<ul>
    		<li>Open another terminal on your host machine, change directory to the folder where you store your sample data, then run the following command:</li>
    		<div class="command">$ scp accesscombined.json root@localhost:/opt</div>
    	</ul>
    	<p><strong>Step 2: </strong>Create a New Splunk Index</p>
    	<ul>
    		<li>Settings --> Indexes --> New Index --> Change the following settings:<br>
    			Index Name:splunkaccesscombine<br>
    			Max Size of Entire Index: 500 MB
    		</li>
    	</ul>
    	<p><strong>Step 3: </strong>Index the Raw Data</p>
    	<ul>
    		<li>Settings --> Data Inputs --> Files &amp; directories --> New --> Change the following settings:<br><br>
    			<strong>Select Source</strong><br>
    			File or Directory: /opt/accesscombined.json<br>
    			Switch to: Index Once<br><br>
    			<strong>Input Settings</strong>
    			Index: splunkaccesscombine<br><br>
    			Review should look like:<br>
    			<img src="img/5.2.1.png" alt="5.2 Splunkaccesscombine Input Review">
    		</li>
    	</ul>
    	<p><strong>Step 4: </strong>Examine the Indexer</p>
    	<ul>
    		<li>Settings --> Indexes --> splunkaccesscombine</li>
    		<li>Run search: index=splunkaccesscombine, time range picker “All time”</li>
    		<li>Run search: index=splunkaccesscombine | top limit=5 "result.status_type", time range picker “All time”</li>
    		<li>Select Visualization: Column Chart</li>
    		<li>Save As Report: Top 5 Status Type - Splunk<br>
    		&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;Permissions: All Apps
    		</li>
    	</ul>

	<a class="jump_target" name="5.3"></a>   	
    <h3>5.3 How to Archive the indexed “splunkaccesscombine” Data into HDFS</h3>
    	<p><strong>Step 1:</strong></p>
    	<ul>
    		<li>Settings --> Virtual Indexes --> Archived Indexes --> New Archived Indexes --> Change the following settings<br>
    			Splunk Index(es): splunkaccesscombine<br>
    			Archived Index Name Suffix: _archive<br>
    			Destination Provider: Hadoop_provider<br>
    			Destination Path in HDFS: /user/root/archive/<br>
    			Order Than: 1 hour(s)<br>
    			<strong>DO NOT</strong> check “Enable Unified Search”<br>
    			<img src="img/5.3.1.png" alt="5.3 Archived Index Setting">
    		</li>
    	</ul>
    	<p><strong>Step 2:</strong></p>
    	<ul>
    		<li>Settings --> Virtual Indexes --> Archived Indexes --> Max Bandwidth (Provider) --> Get Redirected to Providers Setting Interface --> Change the following settings under Archiving Settings<br><br>
    		Tick: Enable Archive Bandwidth Throtting<br>
    		Max Archiving Bandwidth: 1 Mbit/s<br>
    		<img src="img/5.3.2.png" alt="5.3 Archiving Settings">
    		</li>
    	</ul>

    	<p><strong>Step 3: </strong>Manually Trigger the Archiving Process</p>
    	<ul>
    		<p><strong>Note: </strong>Archiving indexed data from Splunk to HDFS requires the bucket to be in Warm or Cold state. Therefore, we can either wait for one day, or restart Splunk.</p>
    		<li>Restart Splunk to force the buckets to change from Hot to Warm: Settings --> Sever Control --> Restart Splunk</li>
    		<li>Run archivingbuckets manually in the search bar: | archivebuckets forcerun=1</li>
    		<p><strong>Note: </strong>Every 60 minutes, the Splunk Archiver App on each indexer should execute the search “= | archivebuckets”. The “| archivebuckets forcerun=1” command will manually trigger bucket copying from the indexer to HDFS, similar to the following command:<br>
    		<div class="command">[root@localhost hadoop-2.9.0]# bin/hdfs dfs -put bucket /user/root/archive</div>
    		</p>
    		<li>Wait until you see the Green Checkmark under the search bar. It might take a few minutes.</li>
    		<img src="img/5.3.3.png" alt="5.3 Manually Trigger the Archiving Process">
    	</ul>
    	<p><strong>Step 4: </strong>Examine the Archived Data</p>
    	<ul>
    		<li>Splunk archiver Overview: Settings --> Virtual Indexes --> Archived Indexes --> View Dashboards<br>
				This option directs you to the Splunk Archiver App interface to examine the archiving process.</li>
			<img src="img/5.3.4.png" alt="5.3 Splunk Archiver Overview">
			<li>Hadoop File System Overview: <a href="http://localhost:50070">http://localhost:50070</a> --> Utilities (drop-down menu) --> Browse the file system --> user --> root --> archive --> splunkaccesscombine_archive --> archive_v3 --> splunkaccesscombine --> 5C8557B3-E95C-4FA2-8817-3EF29196C006 --> 1434931200_1433548800 --> 1434240000_1433548800 --> db_1433926501_1433810160_0 --> journal.gz</li>
			<img src="img/5.3.5.png" alt="5.3 Hadoop File System Overview">
		</ul>
		<p><strong>Step 5: </strong>Verify the Archived Data are Searchable</p>
		<ul>
			<li>Run search: index=splunkaccesscombine_archive| top limit=5 "result.status_type"<br>
      		&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;Time range picker: All time<br>
      		&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;Visualization: Column Chart
      		</li>
      		<li>Save As Report: Top 5 Status Type Archive – Hadoop Data Roll<br>
            &emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;Permissions: All Apps
            </li>
            <li>ResourceManager Web (<a href="http://localhost:8088/cluster">http://localhost:8088/cluster</a>) --> Cluster --> FINISHED --> job starts with “SPLK_” --> FinalStatus --> SUCCEEDED</li>
        </ul>
            <p><strong>Note: </strong>Please DO NOT POWER OFF the VM without stopping the dfs and yarn daemons first. It’s always a good practice to stop all the running processes before turning off the VM (please refer to the following 2 commands). This can help eliminate potential errors after restarting search on Splunk for Hadoop data.</p>
		<ul>
			<li class="command">[root@localhost hadoop-2.9.0]# sbin/stop-yarn.sh</li>
			<li class="command">[root@localhost hadoop-2.9.0]# sbin/stop-dfs.sh</li>
		</ul>

	<a class="jump_target" name="6."></a>
    <h2>6. How to Process Data from MySQL on Splunk</h2>
    
    <a class="jump_target" name="6.1"></a>   	
    <h3>6.1 Description</h3>
    	<p>This section will enable you to Query MySQL database using Splunk DB Connect. We will configure SQL Explorer (dbxquery), DB Inputs, DB Lookups. In the meanwhile, we should also be able to create a report using data from remote database.</p>
    	<ul>
    		<li><strong>Note: </strong>For working with databases from Splunk, it requires Splunk DB Connect App to help integrate structured data source with Splunk real-time machine data collection. After you’ve downloaded and installed Splunk DB Connect, the first step in the DB Connect setup process is installing a Java Database Connectivity (JDBC) database driver. In this section, we have pre-installed and pre-configured both Splunk DB Connect App and MySQL JDBC driver. </li>
    		<li>You can view the settings using CLI under the following path:<br>
    			<div class="command">[root@localhost /]# cd /opt/splunk/etc/apps/splunk_app_db_connect/local</div>
    			<div class="command">[root@localhost /]# cd /opt/splunk/etc/apps/splunk_app_db_connect/drivers</div>
    		</li>
    		<li>For instructions of deploying and using Splunk DB Connect, please refer to the following link:<br>
    		<a href="http://docs.splunk.com/Documentation/DBX/3.1.0/DeployDBX/Checklist">http://docs.splunk.com/Documentation/DBX/3.1.0/DeployDBX/Checklist</a>
    		</li>
    		<li>For instructions of installing database drivers, please refer to the following link:<br>
    		<a href="http://docs.splunk.com/Documentation/DBX/latest/DeployDBX/Installdatabasedrivers">http://docs.splunk.com/Documentation/DBX/latest/DeployDBX/Installdatabasedrivers</a>
    		</li>
    	</ul>

    <a class="jump_target" name="6.2"></a>   
    <h3>6.2 Sample MySQL database</h3>
    	<ul>
    		<li>The sample MySQL database (world database) comes from the following link:<br>
    		<a href="https://dev.mysql.com/doc/index-other.html">https://dev.mysql.com/doc/index-other.html</a>
    		</li>
    		<li>We have imported the above sample data into MySQL instance on the VM. For instruction of loading data into MySQL, please refer to the following link:<br>
			<a href="https://dev.mysql.com/doc/world-setup/en/world-setup-installation.html">https://dev.mysql.com/doc/world-setup/en/world-setup-installation.html</a>
			</li>
			<li>The World Database Schema is as follows:</li>
			<img src="img/6.2.1.png" alt="6.2 The World Database Schema">
			<li>To get familiar with the Sample Data, please run the following commands after SSH into VM:
				<div class="command">[root@localhost opt]# systemctl start mysql</div>
				<div class="command">[root@localhost opt]# mysql -u root -p</div>
				<div class="command">Enter password: splunk123</div>
				<div class="command">mysql> show databases;</div>
				<div class="command">mysql> use world;</div>
				<div class="command">mysql> show tables;</div>
				<div class="command">mysql> select * from city;</div>
				<div class="command">mysql> exit;</div>
			</li>
			<li><strong>Note:</strong><br>
				<div>To <strong>stop</strong> MySQL server, run</div>
				<div class="command">[root@localhost opt]# systemctl stop mysql</div>
				<div>To check the <strong>status</strong> of MySQL server, run</div>
				<div class="command">[root@localhost opt]# systemctl status mysql</div>
			</li>
   		</ul>

    <a class="jump_target" name="6.3"></a>   
   	<h3>6.3 How to Configure Splunk DB Connect for MySQL</h3>
   		<ul>
   			<li>Make sure MySQL is running by this command:
   				<div class="command">[root@localhost opt]# systemctl start mysql</div>
   			</li>
   		</ul>
   		<p><strong>Step 1: </strong>General Settings</p>
   		<ul><li>Splunk Web --> Splunk DB Connect --> Configuration --> Settings --> General<br>
   			JRE Installation Path(JAVA_HOME): /usr/lib/jvm/java-8-oracle
   		</li></ul>
   		<p><strong>Step 2: </strong>Drivers Settings</p>
   		<ul><li>Splunk Web --> Splunk DB Connect --> Configuration --> Settings --> Drivers<br>
   		Make sure MySQL driver is Installed (with green check mark).</li></ul>
   		<p><strong>Step 3: </strong>Databases Identities</p>
   		<ul><li>Splunk Web --> Splunk DB Connect --> Configuration --> Databases --> Identities --> New Identity<br><br>  		
   			Identity Name: mysql_user<br>
			Username: root (your MySQL username)<br>
			Password: splunk123 (your MySQL password)<br>
			<img src="img/6.3.1.png" alt="6.3 Database Identity Settings">
		</li></ul>
		<p><strong>Step 4: </strong>Databases Connections</p>
		<ul><li>Splunk Web --> Splunk DB Connect --> Configuration --> Databases --> Connections --> New Connection
			<p><strong>Settings</strong><br>
				Connection Name: mysql_local<br>
				Identity: mysql_user<br>
				Connection Type: MySQL<br>
				Host: localhost<br>
				Port: 3306<br>
				Default Database: world<br>
			</p>
			<p><strong>Permissions</strong><br>
				Application: Splunk DB Connect<br>
				Sharing: Global
			</p>
			<div><strong>Save</strong></div>
			<img src="img/6.3.2.png" alt="6.3 Database Connection Settings">
			</li>
		</ul>

    <a class="jump_target" name="6.4"></a>   
	<h3>6.4 How to Run dbxquery Command</h3>
		<p>Splunk DB Connect provides the dbxquery command for executing SQL statements and stored procedures within Splunk Enterprise searches and dashboards. You can use SQL explorer to edit your query or write the dbxquery based on the syntax below.</p>
		<p><strong>Step 1: </strong>Create dbxquery</p>
		<ul><li>Splunk Web --> Splunk DB Connect --> Data Lab --> SQL Explorer<br><br>
			Connection: mysql_local<br>
			Catalog: world<br>
			Table: countrylanguage<br>
			Click “Open in Search”<br>
			<img src="img/6.4.1.png" alt="6.4 Dbxquery">
		</li></ul>
		<p><strong>Step 2: </strong>Process Data Further</p>
		<ul><li>To demo data processing further, we can calculate popular languages in the world by the following search command:<br>
			| dbxquery query="SELECT * FROM `world`.`countrylanguage`" connection="mysql_local"<br>
			| top Language<br>
			</li>
			<li>Save As Report: World Popular Languages - MySQL<br>
			&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;Permissions: All Apps
			</li>
		</ul>

    <a class="jump_target" name="6.5"></a>   
	<h3>6.5 How to Use DB Inputs</h3>
		<p><strong>Step 1: </strong>Create a New Splunk Index</p>
		<ul><li>Settings --> Indexes --> New Index --> Change the following settings:<br>
			Index Name: mysqldata<br>
			Max Size of Entire Index: 500 MB
		</li></ul>
		<p><strong>Step 2: </strong>Configure DB Inputs</p>
		<ul><li>Splunk Web --> Splunk DB Connect --> Data Lab --> Inputs --> New Input<br><br>
			<strong>Set SQL Query</strong><br>
			Connection: mysql_local<br>
			Catalog: world<br>
			SQL Editor: SELECT * FROM `world`.`city` WHERE ID > ? ORDER BY ID ASC<br>
			Input Type: Rising<br>
			Rising Column: ID<br>
			Checkpoint Value: 0<br>
			Timestamp: Current Index Time<br>
			Click: Execute SQL (make sure you can preview data before you move to next step)<br>
			<img src="img/6.5.1.png" alt="6.5 SQL Query Settings"><br>
			<strong>Set Porperties</strong><br>
			Name: mysql_cities<br>
			Application: Search &amp; Reporting<br>
			Max Row to Retrieve: 10000<br>
			Fetch Size: &ltblank&gt<br>
			Execution Frequency: 3600<br>
			Source Type: mysql<br>
			Index: mysqldata<br><br>
			<strong>Finish</strong>
		</li></ul>
		<p><strong>Step 3: Validate DB Inputs</strong></p>
		<ul><li>Run Search: index=mysqldata<br>
			You should be able to see the event data from city table.<br>
			<img src="img/6.5.2.png" alt="6.5 Validate DB Inputs">
		</li></ul>
		<p><strong>Extra Step for Debugging</strong></p>
		<ul><li>If you cannot find any event results from the above search, go to:<br>
		 	Splunk Web --> Splunk DB Connect --> Health --> DB Connect Input Health
		 	</li>
		 	<li>If you see FAILED inputs, here is a potential fix:<br>
		 	Splunk Web --> Settings --> Data inputs --> HTTP Event Collector --> Global Settings (top right corner) --> HTTP Port Number: 9088
		 	</li>
		 	<li>Since Splunk HTTP Event Collector (HEC) default port 8088 is being used by Hadoop ResourceManager, we need to assign another port for HEC.
		</li></ul>

	<a class="jump_target" name="6.6"></a>   
	<h3>6.6 How to Use DB Lookup</h3>
		<p><strong>Step 1: </strong>Populate the “summary” index</p>
		<ul><li>Run Search: | dbxquery query="SELECT * FROM `world`.`city`  " connection="mysql_local" | table ID | collect <br>
			<strong>Note: </strong>The collect command adds the results of a search to a summary index that you specify. You must create the summary index before you invoke the collect command.
		</li></ul>
		<p><strong>Step 2: </strong>View the current fields under summary index</p>
		<ul><li>Run Search: index=summary<br>
			<strong>Note: </strong>Currently, there is only “ID” field from the original world table, “CountryCode”, “Name” and “Population” fields are not included.
			<img src="img/6.6.1.png" src="6.6 Overview of Current Summary Index">    
		</li></ul>
		<p><strong>Step 3: </strong>Create Lookup</p>
		<ul><li>Splunk Web --> Splunk DB Connect --> Data Lab --> Lookups --> New Lookup<br><br>
			<strong>Set Reference Search</strong><br>
			Index=summary<br><br>
			<strong>Set Lookup SQL</strong><br>
			Connection: mysql_local<br>
			Catalog: world<br>
			Table: city<br><br>
			<strong>Field Mapping</strong><br>
			Search Fields Mapping:  ID (Match) ID<br>
			Lookup Fields: Population (AS) City_Population<br>
            &emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;&nbsp;CountryCode (AS) Country_Code<br>
            &emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;&nbsp;Name (AS) City_Name<br>
            <img src="img/6.6.2.png" src="6.6 DB Lookup Field Mapping"><br><br>
            <strong>Set Properties</strong><br>
            Name: MySQL_city_lookup<br>
			Application: Search &amp; Reporting<br><br>
			<strong>Finish/Complete</strong><br>
			You can see the generated dbxlookup command under Summary now<br>
			<img src="img/6.6.3.png" src="6.6 dbxlookup Summary">
        </li></ul>
        <p><strong>Step 4: </strong>Enrich the indexed events under summary Index by running lookup against remote database</p>
        <ul><li>Run Search: index="summary" | dbxlookup lookup=MySQL_city_lookup | table ID Country_Code City_Name City_Population | sort - City_Population<br>
        	&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;&nbsp;Time range picker: All time<br>
        	</li>
        	<li>Validate the enriched table:<br>
        	<img src="img/6.6.4.png" src="6.6 Enriched Summary Index">
        	<li>Save As Report: World City Population DB Lookup - MySQL<br>
        	&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;Permissions: All Apps
        	</li>
        </li></ul>

    <a class="jump_target" name="7."></a>
    <h2>7. How to Process Data from Kafka on Splunk</h2>

	<a class="jump_target" name="7.1"></a>       	
    <h3>7.1 Description</h3>
    	<p>This lab will enable you to consume messages from Kafka into a Splunk Indexer and you should be able to create a report based on Kafka data.</p>

	<a class="jump_target" name="7.2"></a>  
    <h3>7.2 Start, Configure and Populate Kafka Server</h3>
    	<p><strong>Note: </strong>If you pre-started ZooKeeper and Kafka, you can skip right into Creating a Topic or Populating an existing Topic sections</p>
    	<p><strong>Step 1: </strong>Start ZooKeeper Server</p>
    	<ul><li>Kafka uses Zookeeper so you need to first start a Zookeeper server if you don’t already have one. You can use the convenience script packaged with kafka to get a quick-and-dirty single-node ZooKeeper instance.<br>
    		<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
    		<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/zookeeper-server-start.sh config/zookeeper.properties</div>
    	</li></ul>
    	<p><strong>Step 2: </strong>Start Kafka Server</p>
    	<ul><li>Open ANOTHER Terminal/Shell and SSH into VM<br>
    		<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-server-start.sh config/server.properties</div>
		</li></ul>
		<p><strong>Step 3: </strong>Create a Topic</p>
    	<ul><li>Open ANOTHER Terminal/Shell and SSH into VM<br>
    		<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
   			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic splunkkafka</div><br>
   			<div>To view the topics that we have created, we can run the list topic command:</div>
   			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --list --zookeeper localhost:2181</div>
   		</li></ul>
   		<p><strong>Step 4: </strong>Send Some Messages</p>
   		<ul><li>Kafka comes with a command line client that will take input from a file or from standard input and send it out as messages to the Kafka cluster. By default, each line will be sent as a separate message.</li>
   			<li>Open ANOTHER Terminal/Shell and SSH into VM<br>
   			<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
   			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-console-producer.sh --broker-list localhost:9092 --topic splunkkafka</div>
   			<div class="command">> This is splunkkafka message 1</div>
   			<div class="command">> This is splunkkafka message 2</div>
   		</li></ul>
		<p><strong>Step 5: </strong>Start a Consumer</p>
		<ul><li>Kafka also has a command line consumer that will dump out messages to standard output.</li>
			<li>Open ANOTHER Terminal/Shell and SSH into VM<br>
			<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic splunkkafka --from-beginning</div>
			<div class="command">This is splunkkafka message 1</div>
			<div class="command">This is splunkkafka message 2</div>
			</li>
			<li><strong>Note: </strong>If you have each of the above commands running in a different terminal then you should now be able to type messages into the producer terminal and see them appear in the consumer terminal. The final layout should be similar to:<br>
			<img src="img/7.2.1.png" alt="7.2 Final Layout of Terminals">
		</li></ul>

	<a class="jump_target" name="7.3"></a>  
	<h3>7.3 How to Use Splunk Add-on for Kafka</h3>
		<p><strong>Step 1: </strong>Download and Install Splunk Add-on for Kafka</p>
		<ul><li>In this VM, we have downloaded and installed this add-on, you can download the add-on from <a href="https://splunkbase.splunk.com/app/2935/">here</a>.</li>
			<li>To install it: Open another terminal on your host machine, change directory to the folder where you store your .tgz file, then run the following command:<br>
			<div class="command">$ scp splunk-add-on-for-kafka_110.tgz@localhost:/opt/splunk/etc/apps</div>
			<div class="command">[root@localhost apps]# tar -xvzf splunk-add-on-for-kafka_110.tgz</div>
		</li></ul>
		<p><strong>Step 2: </strong>Create a New Index</p>
		<ul><li>Splunk Web --> Indexes --> New Index --> Change the following settings:<br>
			Index Name: kafkadata<br> 
			Max Size of Entire Index: 500 MB
		</li></ul>
		<p><strong>Step 3: </strong>Configure the Add-on</p>
		<ul><li>Splunk Web --> Apps (Manage Apps) --> Splunk Add-on Kafka --> Set up<br><br>
			<strong>Add Kafka Cluster</strong><br>
			Kafka Cluster: FavoriteKafkaCluster<br>
			Kafka Brokers: localhost:9092<br>
			Topic Whitelist: splunkkafka<br>
			Partition Offset: Earliest<br>
			Index: kafkadata<br>
			Save<br>
			<img src="img/7.3.1.png" alt="7.3 Kafka Cluster Settings"><br>
			<strong>Add Forwarder</strong><br>
			Forwarder Name: LocalHF<br>
			Heavy Forwarder hostname and Port: localhost:8089<br>
			Heavy Forwarder Username: admin<br>
			Heavy Forwarder Password: splunk123<br>
			Save<br>
			<img src="img/7.3.2.png" alt="7.3 Forwarder Settings"><br>
			<strong>Save</strong><br>
			<img src="img/7.3.3.png" alt="7.3 Overview of Splunk Add-on Kafka Settings">
			</li>
			<li>You can also view these settings using CLI under the following path:<br>
			<div class="command">[root@localhost local]# cd /opt/splunk/etc/apps/Splunk_TA_kafka/local</div>
			<div class="command">[root@localhost local]# vi kafka_credentials.conf</div>
			<div class="command">[root@localhost local]# vi kafka_forwarder_credentials.conf</div>
			</li>
			<li>For more information regarding the configuration, please refer to:<br>
			<a href="http://docs.splunk.com/Documentation/AddOns/released/Kafka/Configuremodularinputs">http://docs.splunk.com/Documentation/AddOns/released/Kafka/Configuremodularinputs</a>
		</li></ul>
		<p><strong>Step 4: </strong>Search Kafka Data on Splunk</p>
		<ul><li>On Splunk Web, run search: index=kafkadata sourcetype="kafka:topicEvent"<br></li>
			<strong>Note: </strong>It may take a few minutes before you can see the results.<br>
			&emsp;&emsp;&ensp;&nbsp;You can keep typing topic messages in the producer and Splunk is working like another consumer.<br>
  			&emsp;&emsp;&ensp;&nbsp;You can see the new topic messages from Splunk Search Results if you refresh your search.<br>
  			<img src="img/7.3.4.png" alt="7.3 Search Kafka Data on Splunk">
  		</ul>

  	<a class="jump_target" name="7.4"></a>  
  	<h3>7.4 How to Use Splunk HEC with Kafka</h3>
  		<p><strong>Step 1: </strong>Create Splunk HEC Data Input</p>
  		<ul><li>Splunk Web --> Settings --> Data Input --> HTTP Event Collector --> Global Settings --> Change the following settings:<br><br>
  			All Token: Enabled<br>
			Default Source Type: access_combined<br>
			Default Index = kafkadata<br>
			Default Output Group = None<br>
			HTTP Port Number: 9088<br>
  			</li>
  			<li>Splunk Web --> Settings --> Data Input --> HTTP Event Collector --> New Token --> Change the following settings:<br><br>
  			<strong>Select Source</strong><br>
			Name: kafka_hec_token<br><br>
			<strong>Input Settings</strong><br>
			Source type: Automatic<br>
			Select Allowed Indexes: kafkadata<br>
			Default Index: kafkadata<br><br>
			<strong>Review</strong><br>
			<img src="img/7.4.1.png" alt="HTTP Event Collector Token Settings"><br>
			<strong>Submit</strong><br>
			Note down the Token Value (For example: 6F6A1A06-4C52-4208-BD50-9A32885518D6)<br>
			<img src="img/7.4.2.png" alt="7.4 Token Value">
  		</li></ul>
  		<p><strong>Step 2: </strong>Create Topic and Start Producer/Consumer</p>
  		<ul><li>Start ZooKeeper Server<br>
    		<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
    		<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/zookeeper-server-start.sh config/zookeeper.properties</div>
    	</li></ul>
  		<ul><li>Start Kafka Server<br>
    		<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
    		<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-server-start.sh config/server.properties</div>
    	</li></ul>
  		<ul><li>Create a Topic<br>
    		<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
    		<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic kafka_hec</div>
		<div>To view the topics that we have created, we can run the list topic command:</div>
   			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --list --zookeeper localhost:2181</div>
    	</li></ul>
  		<ul><li>Send Some Messages<br>
    		<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
    		<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-console-producer.sh --broker-list localhost:9092 --topic kafka_hec</div>
    		<div class="command">> This is kafka_hec message 1</div>
    		<div class="command">> This is kafka_hec message 2</div>
    		<div class="command">> This is kafka_hec message 3</div>
    	</li></ul>
    	<p><strong>Step 3: </strong>Configure Kafka Connect</p>
  		<ul><li>
  			<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
  			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# mkdir splunk_kafka_connect</div>
  			</li>
  			<li>Copy Splunk Kafka Connect into the container
  			  			<div class="command">scp -P 2122 kafka-connect-splunk.tar.gz root@127.0.0.1:/opt/kafka_2.11-1.0.0/splunk_kafka_connect</div>
  			</li>
  			<li>Untar the kafka-connect-splunk.tar.gz package and navigate to the kafka-connect-splunk directory 
  			<div class="command"><strong>root@DF01:/opt/kafka_2.11-1.0.0/splunk_kafka_connect# tar xvzf kafka-connect-splunk.tar.gz</strong></div></li>
  			<li>Adjust values for bootstrap.servers and plugin.path inside config/connect-distributed-quickstart.properties to fit your environment. Default values should work for experimentation</li>
  		</ul>

  		<ul><li>Start Kafka Connect
  			<div class="command"><strong>./bin/connect-distributed.sh config/connect-distributed-quickstart.properties</strong></div></li>
  			<li>Run the following command to create connector tasks. Adjust topics , tasks.max , indexes , sources , sourcetypes and hec settings to fit your deployment</li>
  			<li>To POST a new settings based on our Splunk HEC token and port you can use this example:
  			<div class="command"><strong>
  			curl localhost:8083/connectors -X POST -H "Content-Type: application/json" -d '{
		    "name": "kafka-connect-splunk",
		    "config": {
		       "connector.class": "com.splunk.kafka.connect.SplunkSinkConnector",
		       "tasks.max": "3",
 		      "topics": "kafka_hec",
		       "splunk.sourcetypes": "access_combined",
 		      "splunk.hec.uri": "http://localhost:9088",
		       "splunk.hec.token": "47191d09-af13-4de8-a086-c9dd34bdd7bb",
 		      "splunk.hec.raw": "false",
 		      "splunk.hec.ack.enabled": "false",
 		      "splunk.hec.ssl.validate.certs": "false",
		       "splunk.hec.max.batch.size": "3",
		       "splunk.hec.threads": "3",
		       "splunk.hec.track.data": "false"
 		     }
			}'</strong></div></li>
			<img src="img/7.4.3.0.png" src="7.4 Kafka Connect Splunk configurations" style="width:700px;height:500px;">
 			<p>For example, if splunk.hec.max.batch.size is 3 and we have 7 messages in the producer, then we will only be able to see 6 messages on Splunk.<br>Only when the number of messages in the producer is equal or greater than 9, we will be able to view the 7th message on Splunk.</p>
  			<img src="img/7.4.3.1.png" src="7.4 Final layout of Terminals" style="width:900px;height:600px;">
    		<p><strong>Note: </strong>For mass message input, please refer to the HA section of the documentation<br>
    	</ul>
		<p><strong>Step 4: </strong>Validate Kafka HEC Input on Splunk</p>
		<ul><li>Run Search: index = kafkadata sourcetype=access_combined</li>
			<img src="img/7.4.4.png" src="7.4 Kafka HEC Input on Splunk">
		</ul>

    <a class="jump_target" name="8."></a>
    <h2>8. How to Process Data from Nifi on Splunk</h2>

  	<a class="jump_target" name="8.1"></a>  
    <h3>8.1 Description</h3>
    	<p>This section we will demonstrate two use cases:</p>
    	<p>The first use case will enable you to consume messages from Apache Nifi with the ability to manipulate the messages before consuming them into Splunk indexer. In this section, we will have sample web access combined data with different status codes. Events with unsuccessful status codes will be sent to Splunk through HTTP Event Collector, others will be sent to Splunk through TCP Protocol.</p>
    	<p>The second use case will demonstrate how to use Apache Nifi to extract data from Splunk (REST API) to populate data into external platforms, such as Hadoop, Databases, etc. In this specific case, we extract data from Splunk to populate data into Kafka. We will be able see the extracted data on our Kafka consumer on Terminal.</p>

  	<a class="jump_target" name="8.2"></a>  
    <h3>8.2 How to Configure Splunk for Nifi</h3>
    	<p><strong>Step 1: </strong>Create a New Splunk Index</p>
    	<ul><li>Settings --> Indexes --> New Index --> Change the following settings:<br><br>
	    	Index Name: nifidata<br>
			Max Size of Entire Index: 500 MB
		</li></ul>
		<p><strong>Step 2: </strong>Index TCP Data</p>
		<ul><li>Settings --> Data Inputs --> TCP --> New --> Change the following settings:<br><br>
			<strong>Select Source</strong><br>
			TCP<br>
			Port: 9997<br><br>
			<strong>Input Settings</strong><br>
			Sourcetype: web  access_combined<br>
			App Context: Search &amp; Reporting<br>
			Method: DNS<br>
			Index: nifidata<br><br>
			<strong>Review</strong><br>
			<img src="img/8.2.1.png" alt="TCP Data Input Review"><br>
			<strong>Done</strong>
		</li></ul>
		<p><strong>Step 3: </strong>Index HTTP Event Collector Data</p>
		<ul><li>Settings --> Data Inputs --> HTTP Event Collector --> New Token --> Change the following settings:<br><br>
			<strong>Select Source</strong><br>
			Name: nifi_hec<br><br>
			<strong>Input Settings</strong><br>
			Sourcetype: Automatic<br>
			Select Allowed Indexes: nifidata<br>
			Default Index: nifidata<br><br>
			<strong>Review</strong><br>
			<img src="img/8.2.2.png" alt="HEC Data Input Review"><br>
			<strong>Submit</strong><br>
			Note down the HEC Token Value (We will use it inside Nifi)
		</li></ul>

  	<a class="jump_target" name="8.3"></a>  
	<h3>8.3 Start Nifi UI</h3>
		<p><strong>Step 1: </strong>Pre-configuration</p>
		<ul><li>
			<div class="command">[root@localhost /]# cd /opt/nifi-1.4.0/bin/</div>
			<div class="command">[root@localhost bin]# vi nifi-env.sh</div>
			<div>change settings: <span class="command">export JAVA_HOME=/usr</span></div>
			</li>
			<li>
			<div class="command">[root@localhost nifi-1.4.0]# cd conf</div>
			<div class="command">[root@localhost conf]# vi nifi.properties</div>
			<div>change settings: <span class="command">nifi.web.http.port=9090</span></div>
			<strong>Note: </strong>Nifi default port 8080 is already taken, so we assign port 9090 to Nifi.
			</li>
			<li>
			<div class="command">[root@localhost nifi-1.4.0]# bin/nifi.sh run</div>
		</li></ul>
		<p><strong>Step 2: </strong>Browse to Nifi UI</p>
		<ul><li><a href="http://localhost:9090/nifi/">http://localhost:9090/nifi/</a></li>
		<strong>Note: </strong>To better understand Nifi UI, you can refer to:<br>
		<a href="https://nifi.apache.org/docs/nifi-docs/html/getting-started.html">https://nifi.apache.org/docs/nifi-docs/html/getting-started.html</a>
		</ul>
		<p><strong>Step 3: </strong>Import an Existing Template</p>
		<ul><li>From Operate Palette (on the left), click Upload Template icon. Then Select Template “Splunk_HEC_TCP_RESTQuery.xml” from local computer (in this case).</li>
			<li>Drag the “Templates” window to the middle of the Canvas, Choose Template “Splunk_HEC_TCP_RESTQuery” (in this case).</li>
			<img src="img/8.3.1.png" alt="8.3 Upload and Drag the Template">
			<li>Zoom in to see the details.</li>
			<img src="img/8.3.2.png" alt="8.3 Zoom in for Details">
		</ul>

  	<a class="jump_target" name="8.4"></a>  
	<h3>8.4 How to Configure Nifi Processors for Use Case – Manipulating Data before Consuming into Splunk</h3>
		<p>On Nifi UI</p>
		<ul><li><strong>TailFile</strong><br>
			Right Click TailFile Processor --> Configure --> Properties<br>
			File(s) to Tail: /opt/nifi-1.4.0/splunk_sample_data/access1.log<br>
			<strong>Note: </strong>This is the path where we store the TailFile in our VM file system.
			</li>
			<li><strong>SplitText</strong><br>
			Right Click SplitText Processor --> Configure --> Properties<br>
			Line Split Count: 1<br>
			<strong>Note: </strong>This processor will split each line into a single event.
			</li>
			<li><strong>ExtractText</strong><br>
			Right Click ExtractText Processor --> Configure --> Properties<br>
			Status 3xx-5xx: .*?["][ ]([3,4,5][0-9][0-9])[ ]<br>
			<strong>Note: </strong>This processor will separate the events into 2 streams according to their status code. For events with status code matching the Regular Expression .*?["][ ]([3,4,5][0-9][0-9])[ ], they will be sent to the matched queue processor, otherwise will be sent to unmatched queue processor.
			</li>
			<li><strong>PutSplunk TCP Status 2xx</strong><br>
			Right Click PutSplunk TCP Status 2xx Processor --> Configure --> Properties<br>
			Hostname: localhost<br>
			Port: 9997 (Splunk TCP Port)<br>
			Protocol: TCP<br>
			<strong>Note: </strong>All the event data with status code 2xx from ExtractText Processor will be sent to Splunk using TCP Protocol
			</li>
			<li><strong>Splunk HEC Status 3xx-5xx</strong><br>
			Right Click Splunk HEC Status 3xx-5xx Processor --> Configure --> Properties<br>
			HTTP Method: POST
			Remote URL: <a href="http://localhost:9088/services/collector/raw?sourcetype=access_combined">http://localhost:9088/services/collector/raw?sourcetype=access_combined</a><br>
			Authorization: Splunk {Token Value} (from 8.2 Step 3)<br>
			X-Splunk-Request-Channel: {App specific UUID used by HEC -- generate your own using 'uuidgen' in Linux}<br>
			<strong>Note: </strong>Splunk HTTP Port is configured to be 9088 and all HTTP input from this port will have a defined sourcetype of access_combined.
			</li>
		</ul>

  	<a class="jump_target" name="8.5"></a>  
	<h3>8.5 How to Validate input from Nifi</h3>
		<p><strong>Step 1: </strong>Start (right click each processor --> Start) the following processors IN ORDER:</p>
		<ul><li>TailFile --> SplitText --> ExtractText --> PutSplunk TCP Status 2xx --> Splunk HEC Status 3xx-5xx</li>
			<p><strong>Note: </strong></p>
		</li></ul>
		<ul class="none">
			<li>Wait for a few seconds before starting the next one and pay attention to the byte change under Read/Write row.</li>
			<li>By default, the TailFile processor only run once to process the data in "access1.log". If you want to re-test the nifi processors, please STOP TailFile processor first, then right click TailFile processor --> Configure --> Properties --> change the “File(s) to Tail” to “/opt/nifi-1.4.0/splunk_sample_data/access2.log” or vice versa. We have the same data in both file “access1.log” and “access2.log” for your testing. You can easily switch between these two files.</li>
			<img src="img/8.5.1.png" alt="8.5 Start Nifi Processors">
		</ul>
		<p><strong>Step 2: </strong>Validate input on Splunk</p>
		<ul><li>Run Search: index=nifidata<br>
			This is an overview of all data from Nifi. We can notice there are 2 sources.</li>
			<img src="img/8.5.2.png" alt="8.5 Overview of All Data from Nifi">
			<li>Run Search: index=nifidata status=2*<br>
			We can notice there is only 1 source now. All the events with status code 2xx come from source = tcp:9997</li>
			<img src="img/8.5.3.png" alt="8.5 Nifi Data with Status Code 2xx">
			<li>Run Search: index=nifidata NOT status=2*<br>
			We can notice there is only 1 source now. All the events with status code 3xx – 5xx come from source = http:nifi_hec.</li>
			<img src="img/8.5.4.png" alt="8.5 Nifi Data with Status Code 3xx-5xx">
		</ul>
		<p><strong>Step 3: </strong>Create a Splunk Report</p>
		<ul><li>Run Search: index="nifidata" source="http:nifi_hec" | top limit=10 status<br>
			&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;&nbsp;Visualization: Bar Chart<br>
			Save As Report: Top Errors Status Code - Nifi<br>
		   	&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&emsp;&ensp;Permissions: All Apps</li>
		   	<img src="img/8.5.5.png" alt="8.5 Top Nifi Status Code Report">
		</ul>
	
	<a class="jump_target" name="8.6"></a>  
	<h3>8.6 How to Configure Nifi Processors for Use Case – Extract Data from Splunk (REST API) to Populate Data into External Platforms</h3>
		<p>On Nifi UI</p>
		<ul><li><strong>GetSplunk</strong></li>
			Right Click GetSplunk Processor --> Configure --> Properties<br>
			Scheme: https<br>
			Hostname: localhost<br>
			Port: 8089 (Splunk Management Port)<br>
			Query: search index=splunkaccesscombine | head 100<br>
			Username: admin<br>
			Password: splunk123<br>
			Output Mode: JSON<br>
			Note: This processor handles the settings related to Splunk. It creates a search job with query “index=splunkaccesscombine | head 100” through a call to Splunk REST API.<br><br>
			<li><strong>PublishKafka</strong><br></li>
			Right Click PublishKafka Processor --> Configure --> Properties<br>
			Kafka Brokers: localhost:9092<br>
			Security Protocol: PLAINTEXT<br>
			Topic Name: splunknifi<br>
			Partitioner class: DefaultPartitioner<br>
			Compression Type: none<br>
			Note: This processor handles the settings related to Kafka. It connects to a Kafka broker on localhost:9092 and sends the contents from GetSplunk processor as a message to Apache Kafka using the Kafka 0.10.x Producer API. Messages will be published to topic named “splunknifi” and can be consumed on the Kafka consumer with this topic name.<br><br>
		</ul>

  	<a class="jump_target" name="8.7"></a>  
	<h3>8.7 How to Validate input from Nifi</h3>
		<p><strong>Step 1: </strong>Start ZooKeeper/Kafka Server, Create Topic, Start Consumer on Terminal</p>
		<ul><li>Start ZooKeeper Server</li>
			<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/zookeeper-server-start.sh config/zookeeper.properties</div>
			<li>Start Kafka Server</li>
			<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-server-start.sh config/server.properties</div>
			<li>Create a Topic</li>
			<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic splunknifi</div><br>
			<div>To view the topics that we have created, we can run the list topic command:</div>
			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-topics.sh --list --zookeeper localhost:2181</div>
			<li>Start a Consumer</li>
			<div class="command">[root@localhost /]# cd /opt/kafka_2.11-0.11.0.0</div>
			<div class="command">[root@localhost kafka_2.11-0.11.0.0]# bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic splunknifi --from-beginning</div>
		</ul>
		<p><strong>Step 2: </strong>Start (right click earch processor --> Start) the following processors:<br>
			&emsp;&emsp;&emsp;&ensp;GetSplunk --> PublishKafka
		</p>
		<p><strong>Step 3: </strong>View the data output on Kafka Consumer (Terminal on the bottom right below)</p>
		<ul>
			<img src="img/8.7.1.png" alt="8.7 Final Layout of Terminals">
			<li><strong>Note: </strong>The consumer should keep running until we kill it explicitly using “Control + C”. It is highly recommended to stop it shortly after to examine the data.</li>
		</ul>

	<a class="jump_target" name="9."></a>
	<h2>9. Overview</h2>

  	<a class="jump_target" name="9.1"></a> 
	<h3>9.1 Report Overview</h3>
		<ul>
		<li>So far, we have created reports from data from Hadoop, MySQL, Nifi and Splunk itself (index=splunkaccesscombine). We can view them under Splunk Web --> Reports.</li>
		<img src="img/9.1.1.png" alt="9.1 Report Overview">
		</ul>

  	<a class="jump_target" name="9.2"></a> 
	<h3>9.2 Dashboard Overview</h3>
		<ul><li>Now we can create a dashboard from all the reports we have created (<strong>please make sure Hadoop servers and MySQL server are ACTIVE</strong>):<br>
			Splunk Web --> Dashboards --> Create New Dashboards --> “Splunk Data Fabric Integration Sandbox Demo” --> + A Panel --> New from Report:<br>
		</li></ul>
		<ol class="None">
			<li>Top 5 Status Type – Splunk (Data from Splunk)</li>
			<li>Top 5 Status Type Archive – Hadoop Data Roll (Data from Hadoop Data Roll)</li>
			<li>Top 10 Customer City – Hadoop (Data from Hadoop)</li>
			<li>World Popular Languages – MySQL  (Data from MySQL)</li>
			<li>Top Errors Status Code - Nifi (Data from Nifi)</li>
			<img src="img/9.2.1.png" alt="9.2 Dashboard Overview">
		</ol>

	</div>
</body>
</html>