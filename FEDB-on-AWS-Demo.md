一. FEDB介绍
1.FEDB的应用场景
    FEDB是一款企业级高性能特征工程数据库，串联起机器学习建模和模型应用两个阶段，帮助企业低成本快速拥有AI模型的能力，让算法工程师也能使用python交付上线模型。
    构建 AI 功能的数据系统要求低延迟、存储量级大、吞吐量高，FEDB实现了计算存储一体化，能够实现特征的实时存储和计算，保证线上线下一致性。随着实时推荐业务场景的增多，风控、营销、物流等领域的数据计算要求越来越高。 “实时决策” 的重要性也越发凸显出来，充分发挥数据的实效价值能够最大化业务效果，在不同领域都能有较大程度的提升，例如：在实时金融风控领域及时侦测交易风险，使客户损失降低30%~50%；在实时零售领域实现实时个性化产品推荐，使用户月活提升12%~18%；在实时工业定价中动态预测工业品价格，使供应链风险降低16%~27%。
2.为什么选择FEDB
    实时推荐场景建模门槛高，时序特征构建复杂，传统构建时序特征方法容易出错，且开源工具对其支撑度不够。人员跨多部门协作，在线分离架构不合理且在线动态维护困难，推荐效果差强人意等，这些都是AI时代需要解决的问题。FEDB采用计算存储一体化的方法，支撑海量原始数据的存储，源头减少人为“加工”干扰，让机器去学习，去做高层级的抽象表达。并加速数据提取和使用过程，充分利用时序特征，优化模型效果；降低批量/实时计算分离的系统架构带来的复杂性；便于对软硬一体进行优化。FEDB能够在支持高效率开发的同时保证性能优势。只需编写离线特征工程脚本，即可免开发一键模型投产，保证线上线下一致性；覆盖端到端建模应用全流程；成本低，减少二次开发成本，上线效率提升30%-50%；支持时序数据上亿维度特征，在线性能能够满足硬实时AI应用性能需求；存储和读取查性能远超同类时序数据库, 毫秒级响应。
3.FEDB端到端实践
    我们选择出行领域中出租车行程耗时预测作为demo，来展示FEDB的端到端预测功能。最初的输入原始数据包括出发位置、下车位置、出行人数等信息，可以存储在实时特征数据库中。通过sql特征计算，FEDB可以快速获取重要信息，并通过模型预测出打车时长进行结果输出。FEDB可以在任意机器学习平台上使用，AWS（Amazon Web Services）是集机器学习、spark集群、数据存储、计算资源于一体的云计算服务平台，接下来我们使用AWS平台搭建FEDB服务并完成demo预测。

二. 基于AWS平台的FEDB
您可以在Amazon云平台AWS上搭建FEDB环境和模型，不需要您在本机进行环境配置，可以在线上完成所有工作，如下图所示：


我们为您准备了使用FEDB预测出租车行程耗时的Demo教程，您可以跟从以下步骤完成AWS上FEDB的搭建和运行工作。


简单部署fedb在EC2，目前是单机版。
获取本机ip
hostname -i
假设ip为ipa
安装jdk
安装jdk，并且将其加入到环境变量中
部署zk
wget https://downloads.apache.org/zookeeper/zookeeper-3.4.14/zookeeper-3.4.14.tar.gz
tar -zxvf zookeeper-3.4.14.tar.gz && cd zookeeper-3.4.14
mv conf/zoo_sample.conf conf/zoo.conf
./bin/zkServer.sh start
说明此时的zk的地址为ipa:2181
部署fedb
下载压缩
wget https://storage.4paradigm.com/api/public/dl/MhpxvBkl/fedb-cluster-2020-08-11-b5b57be.tar.gz
tar -zxvf fedb-cluster-2020-08-11-b5b57be.tar.gz
cd fedb-cluster-2020-08-11-b5b57be
修改conf/tablet.flags配置
修改endpoint
修改zk_cluster为已经启动的zk集群地址. ip为zk所在机器的ip, port为zk配置文件中clientPort配置的端口号. 如果zk是集群模式用逗号分割, 格式为
ip1:port1,ip2:port2,ip3:port3
如果和其他FEDB共用zk需要修改zk_root_path
--endpoint=ipa:9527
--role=tablet
--zk_cluster=ipa:2181
--zk_root_path=/fedb_cluster
修改conf/nameserver.flags
修改endpoint
修改zk_cluster为已经启动的zk集群地址
如果和其他FEDB共用zk需要修改zk_root_path
--endpoint=ipa:6527
--role=nameserver
--zk_cluster=ipa:2181
--zk_root_path=/fedb_cluster
注1: endpoint不能用0.0.0.0和127.0.0.1**
注2: 如果此处使用的域名, 所有使用rtidb的client所在的机器都得配上对应的host. 不然会访问不到
启动
./bin/start_ns.sh start
./bin/start.sh start

Part1-SQL特征构建
方法一：Sagemaker-Livy-EMR
首先使用Livy建立Sagemaker Notebook与EMR的联系。
为了方便在 Amazon SageMaker Notebook 与 Spark EMR 集群之间建立连接，需要使用 Livy。Livy 是一个开源 REST 接口，无需 Spark 客户端便可从任何位置与 Spark 集群交互。该操作过程主要涉及到的产品有：
EMR：集群服务
EC2：计算资源
Sagemaker：机器学习平台
S3：存储服务
1、连接Sagemaker与EMR通路
官网详细步骤文档：【在 Amazon EMR 中构建由 Spark 支持的 Amazon SageMaker Notebook】
通过如上步骤您需要完成：创建EMR集群，本示例中选择EMR 6.0.0，设置EC2安全组，Sagemaker Notebook终端设置。
2、提交任务到集群：
在上一步骤完成Sagemaker与EMR连接后，我们通过notebook的terminal终端提交任务。
首先需要创建S3存储桶（bucket）用于保存必要文件，在aws控制台顶部服务菜单中选择S3可以进入下图界面，创建过程中需要自定义存储桶名称与权限。


获取必需文件：
fe.py (接下来需要更改设置数据的input和output路径)
fespark.zip
input数据
fespark.jar
为获取并将以上数据保存到S3中，在第1步中创建的Sagemaker Notebook的笔记本terminal终端里运行以下命令：
git clone https://github.com/4paradigm/SageMakerWithFEDB.git
cd SageMakerWithFEDB
#  下载jar包和demo数据
wget https://storage.4paradigm.com/api/public/dl/euvK52oV/fesql-spark-0.0.1-SNAPSHOT-with-dependencies.jar
wget https://storage.4paradigm.com/api/public/dl/EZ55KLMS/train_data.snappy.parquet

文件下载之后，需要对fe.py文件进行编辑，以修改输入输出路径：
nano fe.py

# 编辑路径

ctrl+x
y
enter
将数据转存到S3中，注意parquet文件要单独放在fe_input路径，不要与别的文件放在一起。
aws s3 cp fesql-spark-0.0.1-SNAPSHOT-with-dependencies.jar {你的s3目录}
aws s3 cp train_data.snappy.parquet {你的s3目录}
aws s3 cp fe.py {你的s3目录}
aws s3 cp fespark.zip {你的s3目录}

至此，您上传任务所需要的文件模块已经准备好了，您同时可以在S3的服务界面中可以看到上传的文件：

接下来继续在此终端进行操作，使用第1步配置好的Livy上传任务，键入以下命令：（这里会用到第1步中您记下的<EMR 主实例私有 IP>）
curl -X POST --data '{"file": "s3://xxx/fe.py", "className": "com.example.SparkApp", "jars":["s3://xxx/fespark.jar"], "pyFiles": ["s3://xxx/fespark.zip"], "numExecutors":2, "executorCores":1, "executorMemory":"4G", "driverMemory":"4G"}' -H "Content-Type: application/json" <EMR 主实例私有 IP> :8998/batches
其中<EMR 主实例私有 IP>可以换为 http://ec2-xx-xx-xx-xx.compute-1.amazonaws.com （在EMR集群中可找到的DNS）

可以使用下面命令查看log信息：
curl <EMR 主实例私有 IP>:8998/batches | python -m json.tool

执行完成后在输出s3目录看到如下文件：
_SUCCESS
partxxxxx.csv
...
则表示正确产生了特征输出。

方法二：本机终端连接AWS EMR
除方法一外，也可以通过本机终端连接AWS EMR来完成上述操作。
1、创建 Amazon EC2 密钥对
Amazon EMR 使用 Amazon Elastic Compute Cloud (Amazon EC2) 密钥对，以确保只有您可以访问您启动的实例。要以 SSH 方式直接连接到集群的主节点，必须提供与该密钥对关联的 PEM 文件。（若您已有密钥对，可以跳过此步骤）：
进入 Amazon EC2 控制台
在“导航”窗格中，单击“密钥对”。
在“密钥对”页面，单击“创建密钥对”。
在“创建密钥对”对话框中，输入密钥对名称，例如 mykeypair。
单击 创建
将生成的 PEM 文件保存到安全的位置。

2、创建您的EMR集群
可使用快速创建选项，选择emr-6.0.0、spark，并记下您自定义的集群名称。注意在安全与访问中选择您上一步创建的密钥对。

3、设置EC2中安全组
需要在master安全组中编辑ssh和icml-ipv4的入站规则，添加本机ip地址。

4、使用ssh连接到EMR Master节点
请参考官方文档：【使用 SSH 连接主节点】
注：连接之后需要安装git，才能继续接下来步骤：
yum install git

5、提交任务
git clone https://github.com/4paradigm/SageMakerWithFEDB.git cd SageMakerWithFEDB
# 将s3上面的包下载下来
aws s3 cp s3://xxxxx/fesql-spark-0.0.1-SNAPSHOT-with-dependencies.jar .
#下载jar包
wget https://storage.4paradigm.com/api/public/dl/euvK52oV/fesql-spark-0.0.1-SNAPSHOT-with-dependencies.jar
wget https://storage.4paradigm.com/api/public/dl/EZ55KLMS/train_data.snappy.parquet
aws s3 cp train_data.snappy.parquet {你的s3目录}
更新fe.py 里面fe_input 变量为 train_data.snappy.parquet 在s3上面的路径 和 更新fe_output 变量为你的一个s3目录，用于保存特征输出结果
# 通过spark-submit提交任务到yarn集群
sh fe.sh
执行完成后在输出s3目录看到如下文件：
_SUCCESS
partxxxxx.csv
...
则表示正确产生了特征输出。
方法二步骤也可参考： https://github.com/4paradigm/SageMakerWithFEDB
Part2-模型预测
1、文件获取
（如果您在Part1中已经克隆SageMakerWithFEDB文件夹，可以跳过此步骤）
git clone https://github.com/4paradigm/SageMakerWithFEDB.git
2、上传到Sagemaker Notebook

下载 fedb包 https://files.pythonhosted.org/packages/5f/3b/3bd274fef3b83de4aae1a63c20c7d9d4275db03b713a9d3409e8e99c4e61/fedb-2.0.0.0.linux-x86_64.tar.gz

下载 notebook文件 https://milandemo.s3.cn-northwest-1.amazonaws.com.cn/fedb/train_linear_fedb_demo.ipynb

在文件夹中找到 train-linear.ipynb，再打开您在Part1中创建的笔记本实例，点击右上侧的 upload 进行上传，上传后如下图所示：

进入文件，根据在Part1中数据的存储位置修改您的存储桶（bucket）和键位置（key）：

可一次性运行所有模块（您也可以选择依次运行每个模块），此过程可能花费几分钟的时间，请保持耐心。
3、运行过程：
首先从容器库中引入sagemaker内置函数（linear-learner）：

建立estimater并设置超参数：

训练模型（此过程需要几分钟时间）：

建立终端节点，并将模型部署到终端节点上（此过程需要几分钟时间）：

如果你已经部署过终端节点，可以指定endpoint进行导入（更快速）：

在predict推理时对原始特征进行输入：

经过FEDB计算能够输出特征：

在最后测试阶段，如果能够输出下图结果，则运行成功。

如果您想了解更详细的程序细节，请参考【AWS Amazon SageMaker 开发者文档】