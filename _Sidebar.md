<div class="headline">![](img/logo.png)</div>

<div class="main">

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



<a class="jump_target" name="1.1"></a>
