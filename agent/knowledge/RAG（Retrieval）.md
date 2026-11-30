# RAG（Retrieval）

Retrieval 就是“检索”，检索步骤相关的内容包括，数据的获取、切分、向量化、向量存储、向量检索等模块。

# Retrieval模块设计的意义

## 大模型的局限

### 知识滞后

LLM训练数据有截止日期，无法及时反映最新的数据或动态变化。

### 知识缺失

大语言模型（LLM）的训练依赖于网络上 海量公开的静态数据，而某些特定领域（如企业内部资料、转悠技术文档等）或你的私有数据是缺乏的，导致模型回复时生成不准确甚至虚构的回复。

### 幻觉

LLM在生成回答时，可能会“胡言乱语”，这种现象称之为LLM的“幻觉”。“幻觉”可以体现为错误陈述、编造事实、错误的复杂推理或复杂语境下理解能力不足。

**幻觉问题的的严重性：**

大模型生成内容的不可控，尤其是在金融和医疗领域等领域，一次金额评估的错误，一次医疗诊断的十五，哪怕只出现一次都是致命的。

**幻觉产生的原因：**

*   训练知识存在偏差，这些错误信息被LLM学习后在输出中复现。
    
*   LLM训练时过度泛化，将普通的模式应用在特定场合导致不准确输出。
    
*   LLM本身没有真正学习到训练数据中深层次的含义，导致在一些需要深入理解或复杂推理的任务中出错。
    
*   LLM缺乏某些领域的相关知识，在面临这些领域的相关问题时编造不存在的信息。
    

## 什么是RAG

RAG（Retrieval-Augmented Generation，检索增强生成）是一种结合信息检索（Retrieval）与文本生成（Generation）的技术，旨在提升大语言模型在回答问题时的准确性和可靠性。

检索流程如下：

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/6108e37e-a6b5-4bc2-ab6b-b06b4b14d664.png)

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/0366ee69-a775-48c8-a2a9-6fcade11e199.png)

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/ae44fda5-67e0-49b6-bded-bd19320d884c.png)

如果LangChain相当于给LLM这个“大脑”安装了“四肢和躯干”，RAG则是为LLM提供了接入“人类知识图书馆”的能力。

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/d7766c66-8dbf-43a7-9910-6af68945c912.png)

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/ac3f5dc4-4714-4df7-b1c7-709159ff7ea9.png)

## RAG优缺点

### 优点

*   相比于提示词工程，RAG有更丰富的上下文和数据样本，可以不需要用户提供过多的背景描述，就能生成比较符合用户预期的答案。
    
*   相比于模型微调，RAG可以提升问答内容的时效性和可靠性。
    
*   在一定程度上保护了业务数据的隐私性
    

### 缺点

*   由于每次问答都涉及外部系统数据检索，因此RAG的响应延时相对较高。
    
*   引用外部知识数据会消耗大量的模型Token资源
    

## RAG工作流程

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/1e8cdb32-cac8-4271-b61e-26a8689a028a.png)

### Step 1：Source（数据源）

指的是RAG架构所外挂的知识库：

1.  原始数据源类型多样：如视频、图片、文本、代码、文档等
    
2.  形式的多样性
    
    *   可以是上百个csv文件，可以是上千个json文件，也可以是pdf文件
        
    *   可以是某一个业务流程外放的API，可以是某个网站的实时数据等
        

### Step 2：Load（加载）

文档加载器（Document Loaders）负责将来自不同数据源的非结构化文本加载到内存，称为 文档（Document）对象。

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/4a5b8c20-ca8d-445a-ab13-985cc000b9bc.png)

文档加载器还支持 “延迟加载” 模式，以缓解处理大文件时的内存压力。

### Step 3：Transform（转换）

文档转换器（Document Transformers）负责对加载的文档进行转换和处理，以便更好地适应下游任务的需求。

文档转换器提供了一致的接口（工具）来操作文档，主要包括以下几类：

*   文本拆分器（Text Splitters）：将长文本拆分成语义上相关的小块，适应语言模型的上下文窗口限制。
    
*   冗余过滤器（Redundancy Filters）：识别并过滤重复的文档。
    
*   元数据提取器（Metadata Extractors）：从文档中提取标题，语调等结构化元数据。
    
*   对话转换器（Conversational Transformers）：将非结构化对话转换为问答格式的文档。
    

文档转换器是LangChain处理管道中非常重要的一个组件，它丰富了框架对文档的表示和操作能力。

#### Text Splitting（文档拆分）

*   **拆分/分块的必要性**：前一个环节加载后的文档对象可以直接传入文档拆分器进行拆分，而文档切块后才能向量化并存入数据库中
    
*   **文档拆分器的多样性**：LangChain提供了丰富的文档拆分器，不仅能够拆分普通文本，还能切分md，JSON，HTML、代码等特俗格式的文本。
    
*   **拆分/分块的挑战性**：实际拆分操作中需要处理许多细节问题，不同类型的文本、不同的使用场景 都需要采用不同的分块策略。
    

在构建RAG应用程序的整个流程中，拆分/分块是最具挑战性的环节之一，它显著影响检索效果。不同的使用场景和数据类型都会影响分块策略的选择。

### Step 4：Embed（嵌入）

文档嵌入模型（Text Embedding Models）负责将文本转换为向量表示，即模型赋予了文本计算机可理解的数值表示，使文本可用于向量空间中的各种运算。

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/a6e08635-a5cb-41dc-9d35-6d4f0ab013dd.png)

*   实现原理：通过特定算法将语义信息编码为固定维度的向量，具体算法细节需深入了解。
    
*   关键特性：相似的词语在向量空间中距离相近，例如“猫”和“犬”的向量夹角小于“猫”和“汽车”。
    

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/ce04813c-4c17-4eff-afa7-5661518cf878.png)

文本嵌入为LangChain中的问答、检索、推荐等功能提供了重要支持。

*   **语义匹配**：通过计算两个文本向量余弦相似度，判断他们在语义上的相似度，实现语义匹配。
    
*   **文本检索**：通过计算不同文本之间的向量相似度，可以实现语义搜索，找到向量空间中最相似的文本。
    
*   **信息推荐**：根据用户的历史记录或兴趣嵌入生成用户向量，计算不同信息的向量与用户向量的相似度，推荐相似的信息。
    
*   **知识挖掘**：可以通过聚类，降维等手段分析文本向量的分布，发现文本之间的潜在关联，挖掘知识。
    

### Step 5：Store（存储）

LangChain 还支持把文本嵌入存储到向量存储或临时缓存，以避免需要重新计算他们，这就出现了数据库，支持这些嵌入的高效存储和搜索的需求。

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/4c3e5b3b-bcf7-4637-9317-76c460552052.png)

### Step 6：Retrieval（检索）

检索器（Retrieval）是一种用于响应非结构化查询的接口，可以返回符合查询要求的文档。

LangChain提供了一些常用的检索器。如 向量检索器、 文档检索器、 网站研究检索器 等。

通过配置不同的检索器，LangChain可以灵活地平衡检索的精度、召回率与效率。检索结构将为后续的问答生成提供信息支持，以产生更加准确和完整的回答。

# 文档切分器 Text Splitters

## 为什么分割、切块、分块

获取Document对象后，需要将其切分成一个个小块（Chunk）。之所以要进行切分是出于以下考虑：

长文档问题：大模型存在最大输入的token限制，如果一个document非常大，在输入大模型时会 被截断，导致信息缺失。

检索精度：document可能包含 非常多无关的信息，这些无效信息会干扰大模型的生成。而小块检索更精准。

成本控制：减少不必要的token消费。

无论是在存储还是检索过程中，都以这些块（chunkl）为基本单位，这样能有效地避免内容噪声干扰和超出最大token的问题。

## chunking拆分策略

1.  根据句子切分：这种方法按照自然句子边界进行切分，以保持语义完整性。
    
2.  按照固定字符数来切分：这种策略根据特定的字符数量来划分文本，但可能会在不适当的位置 切断句子。
    
3.  按固定字符数来切分，结合重叠窗口（overlapping windows）：此方法与按字符数切分相似，但通过重叠窗口技术避免切分关键内容，确保信息连贯性。
    
4.  递归字符切分方法：通过递归字符方式动态确定切分点，这种方法可以根据文档的复杂性和内容密度来调整快的大小。
    
5.  根据语义内容切分：这种高级策略一句文本的语义内容来划分快，旨在保持相关信息的集中和完整，适用于需要高度语义保持的应用场景。
    

策略选择建议：

*   第 2、3 种方法：主要基于字符进行文本切分，不考虑文章的实际内容和语义
    
*   第 4 种递归方法：更加灵活和高效，结合固定长度切分和语义分析，通常是首选策略
    
*   第 5 种方法：虽然能精确切分出完整的主题段落，但效率较低，处理速度较慢
    

### CharacterTextSplitter：Split by character

参数说明：

chunk\_size：每个切块的最大字符数量，默认值为4000

chunk\_overlap：相邻两个切块之间的最大重叠字符数量，默认值200.为了保证段与段之间语义完整，可以设置每个块之间有一部分重叠。

separator：分割使用的分隔符，默认值为“\n\n”

length\_function：用于计算切块长度的方法。

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/a8ca0738-259a-4333-a207-8dd353713e4d.png)

```json
# 1.导入相关依赖
from langchain_text_splitters import CharacterTextSplitter
# 2.示例文本
text = """
LangChain 是一个用于开发由语言模型驱动的应用程序的框架的。它提供了一套工具和抽象，使开发者
能够更容易地构建复杂的应用程序。"""

# 3.定义字符分割器
splitter = CharacterTextSplitter(
chunk_size=50, # 每块大小
chunk_overlap=5,# 块与块之间的重复字符数
#length_function=len,
separator="" # 设置为空字符串时，表示禁用分隔符优先
)
# 4.分割文本
texts = splitter.split_text(text)
# 5.打印结果
for i, chunk in enumerate(texts):
print(f"块 {i+1}:长度：{len(chunk)}")
print(chunk)
print("-" * 50)

块 1:长度：49
LangChain 是一个用于开发由语言模型驱动的应用程序的框架的。它提供了一套工具和抽象，使
开发
--------------------------------------------------
块 2:长度：22
象，使开发者能够更容易地构建复杂的应用程序。
--------------------------------------------------

```

**separator 优先原则：**当设置了separator（如"。"），分割器会首先尝试在分隔符处分割，然后再考虑chunk\_size。这是为了避免在句子中间硬性切断。这种设计是为了：

*   优先保持语义完整性（不切断句子）
    
*   避免产生无意义的碎片（如半个单词/不完整句子）
    
*   如果chunk\_size比片段小，无法拆分片段，导致overlap失效。
    
*   chunk\_overlap仅在合并后的片段之间生效（如果chunk\_size足够大）
    

### RecursiveCharacterTextSplitter：最常用

递归字符文本切分器，遇到特殊字符时进行分割。默认情况下，它尝试进行切割的字符包括\["\n\n","\n","","，"\]。

优先按更 自然的文本边界切分（使用切割的字符），若切分后的片段扔过大，再逐级退化到更细粒度的分隔符，以此类推。最后按照 chunk\_size 与 chunk\_overlap 组织为最终的chunk。

> 它的价值在于，尽量保持语义完整，同时把片段控制在embedding与检索更友好的长度范围内

特点：

*   **保留上下文：**优先在自然语言边界（如段落、句子结尾）处分割，减少信息碎片化。
    
*   **智能分段：**通过递归尝试多种分隔符，将文本分割为大小接近chunk\_size 的片段。
    
*   **灵活适配：**适用于多种文本类型，是LangChain中最通用的文本拆分器。
    

**RecursiveCharacterTextSplitter 底层处理逻辑**

**①先拆分**

1.  底层的self.\_split\_text()按照分隔符列表的顺序应用当前递归层可用的第一个分隔符，将文档切成若干块。
    
2.  如果切分后的块大小 > chunk\_size 则调用self.\_split\_text()用下一个分隔符递归处理大块
    
3.  直至所有块大小都不超过chunk\_size，停止递归
    

**②后合并**

合并过程不是一次完成的，为了便于理解抽象为一次合并，最终得到的完整块列表为final\_chunks

1.  便利切分后的chunk列表。对每个当前chunk，先判断若将其加入候选窗口后，是否会使候选窗口的长度超过chunk\_size。若超过，则先将历史块合并为整体，添加到final\_chunks
    
2.  然后从候选列表左侧逐个弹出chunk，直至：
    
    1.  剩余chunk拼接后的累计长度不大于chunk\_overlap
        
    2.  并且剩余部分 + 下一个chunk的长度+合并分隔符长度之和不超过chunk\_size
        
    3.  这样可以让拆分过细的小块同时出现在前后两个相邻的块中
        
3.  处理完成后，就得到了满足chunk\_size约束，并且按照chunk\_overlap保留重叠区域的chunk列表
    

**③直观理解**

拆分可以理解为 **下探**：即对超长块继续递归细分

合并可以理解为 **回溯**：把将已经得到的合格小块顺序重新组织为最终chunk，并且相邻chunk之间保留overlap

流程如下

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/bc4c5d7e-06fd-4d48-b481-c9916078c561.png)

### TokenTextSplitter：Split by tokens

除了字符以外，还可以：按token的数量分割，将长文本切分成多个小块。

### SemanticChunker：语义分块

SemanticChunking（语义分块）是LangChain中一种更高级的文本分割方法，它超越了传统的基于字符或固定大小的分块方式，而是根据文本的语义结构进行智能分块，使每个分块保持语义完整性，从而提高检索增加生成RAG等应用的效果。

语义分割 vs传统分割

| 特性 | 语义分割（SemanticChunker） | 传统字符分割（RecursiveCharacter） |
| --- | --- | --- |
| 分割依据 | 嵌入向量相似度 | 固定字符/换行符 |
| 语义完整性 | 保持主题连贯 | 可能切断句子逻辑 |
| 计算成本 | 高（需嵌入模型） | 低 |
| 适用场景 | 需要高语义一致性的任务 | 简单文本预处理 |

通过将文本转化为向量（Embedding），去计算前后句子的语义差异，当发现前后两句话的语义变化很大（超过设定的阈值）时，就在这里一刀切断。这样能保证切分出来的每一个文本块（chunk）在含义上是完整、连贯的。

```json
#代码示例
from langchain_experimental.text_splitter import SemanticChunker
from langchain_openai.embeddings import OpenAIEmbeddings

# 加载文本
with open("asset/load/09-ai1.txt", encoding="utf-8") as f:
    state_of_the_union = f.read()

# 获取嵌入模型
embed_model = OpenAIEmbeddings(model="text-embedding-3-large")

# 获取切割器
text_splitter = SemanticChunker(
    embeddings=embed_model,
    breakpoint_threshold_type="percentile",  # 断点阈值类型
    breakpoint_threshold_amount=65.0         # 断点阈值数量
)

# 切分文档
docs = text_splitter.create_documents(texts=[state_of_the_union])
```

**breakpoint\_threshold\_type 参数说明**

| 类型 | 原理说明 | 适用场景 |
| --- | --- | --- |
| percentile | 计算相邻句子嵌入向量的余弦距离，取距离分布的第 N 百分位值作为阈值 | 常规文本（如文章、报告） |
| standard\_deviation | 以均值 + N 倍标准差为阈值，识别语义突变点 | 语义变化剧烈的文档 |
| interquartile | 用四分位距（IQR）定义异常值边界，超过则分割 | 长文档（如书籍） |
| gradient | 基于嵌入向量变化的梯度检测分割点 | 实验性需求 |

breakpoint\_threshold\_amount 参数说明

作用：控制分割的粒度敏感度

值越小：分割越细（块越多）

值越大：分割越粗（块越少）

| 模式 | 取值范围 |
| --- | --- |
| percentile | 0.0~100.0，默认值是 95.0 |
| standard\_deviation | 浮点数（如 1.5 表示均值 + 1.5 倍标准差） |
| interquartile | 倍数（如 1.5 是 IQR 标准值） |

# 文本嵌入模型 Text Embedding Models

Text Embedding Models：文档嵌入模型，提供将文本编码为向量的能力，即文档向量化。文档写入和用户查询匹配 前都会先执行文档嵌入编码，即向量化。

![image.png](https://alidocs.oss-cn-zhangjiakou.aliyuncs.com/res/XNkOM5K6DvVeKOY7/img/859df5bd-0e06-4285-a594-978fbdee8b8b.png)

LangChain中针对向量化模型的封装提供了两种接口，一种针对 句子的向量化embed\_query，一种对文档的向量化（embed\_documents）。

## 句子向量化（embed\_query）

```json
from langchain_openai import OpenAIEmbeddings

# 初始化嵌入模型
embeddings_model = OpenAIEmbeddings(model="text-embedding-ada-002")

# 待嵌入的文本句子
text = "What was the name mentioned in the conversation?"

# 生成一个嵌入向量
embedded_query = embeddings_model.embed_query(text=text)

# 查看前5个元素的值
print(embedded_query[:5])
# [0.005329647101461887, -0.0006122003542259336, 0.0389961302280426, ...]

print(len(embedded_query))
# 1536
```

## 文档向量化（embed\_documents）

接收的参数是字符串数组

```json
from langchain_openai import OpenAIEmbeddings

# 初始化嵌入模型
embeddings_model = OpenAIEmbeddings(model="text-embedding-ada-002")

# 待嵌入的文本列表
texts = [
    "Hi there!",
    "Oh, hello!",
    "What's your name?",
    "My friends call me World",
    "Hello World!"
]

# 生成嵌入向量
embeddings = embeddings_model.embed_documents(texts)

for i in range(len(texts)):
    print(f"{texts[i]}:{embeddings[i][:3]}")
```

# 向量存储（Vector Stores）

将文本向量化之后，下一步就是进行向量的存储。包括两部分

| 功能 | 说明 |
| --- | --- |
| 向量的存储 | 将非结构化数据向量化后，完成存储 |
| 向量的查询 | 查询时，嵌入非结构化查询并检索与嵌入查询"最相似"的嵌入向量 |

### 向量数据库的理解

类比说明：假设你是一名摄影师，拍了大量的照片

*   传统关系型数据库：可以存储照片的元数据（拍摄时间、地点、相机型号等）
    
*   向量数据库：当你想要根据照片的内容（如颜色、纹理、物体等）进行搜索时，向量数据库可以派上用场
    

工作原理：

1.  构建一个多维空间，使得每张照片特征都存在于这个空间内
    
2.  此照片的信息将作为一个点存储于其中
    
3.  将这些点与空间坐标轴的原点相连接，就成为了一条条向量
    
4.  利用向量的计算进一步获取更多的信息
    

> 注意：在向量数据库中进行检索时，检索并不唯一的、精确的，而是查询和目标向量最为相似的一些向量，具有模糊性

知识库的检索，涵盖了RAG的核心生命周期：

文档加载 → 文本切分 → 向量化 → 向量数据库存储 → 相似度检索 → 大模型结合上下文生成回答

创建collection

```python
# 如果 collection 已存在，先删掉，防止重复写入冲突
if client.has_collection(collection_name=COLLECTION_NAME):
client.drop_collection(collection_name=COLLECTION_NAME)
# 创建一个新的向量集合
# MilvusClient 默认使用简化的 Schema：主键名为 "id" (INT64)，向量字段名为 "vector"
client.create_collection(
collection_name=COLLECTION_NAME,
dimension=EMBED_DIM, #Milvus 需要提前在内存中为你开辟正好能容纳 1024 维向量的空
间
metric_type="COSINE" # 相似度度量标准：余弦相似度（数值越大越相似）
)
```

相似度检索时，检索的原理：

metric type = "COSINE"

含义：指定距离度量（相似度计算）的标准。这里使用的是余弦相似度（Cosine Similarity）。

作用：当用户提问时，系统会把提问也变成向量，然后去数据库里找“最相似”的本地文本向量。但怎么定义“相似”呢？向量数据库需要知道计算规则。COSINE（余弦相似度）关注的是两个向量在方向上的夹角：

如果两个方向完全一致（代表文本意思极度接近），余弦值接近1。

如果方向正交（毫无关系），值接近0 。

结论：在RAG检索时，会帮助你计算用户问题与数据库中所有文本的余弦相似度，并把得分（Score）从大到小排序，把得分最高（最相似）的前K个片段还给你。（注：除了SOSINE之外，常见的还有L2欧氏距离，IP内积等）。

在复杂的RAG项目中，文档加载与切分是最关键也是最复杂的部分，