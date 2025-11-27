# LAB 2.1: RDD BASICS & MAP OPERATIONS




## Aperçu de ce lab 


## Architecture du Projet
```
project-root/
│
├── ecommerce/
│   ├── customers1.csv
│   ├── products.csv
│   ├── orders.csv
│   └── summary/
│       └── part-0000-*.csv
│
├── scripts/
│   └── lab2_explore_data.py
│
└── description.md
```


# Output lab2_partitions.py
```
======================================================================
UNDERSTANDING RDD PARTITIONS
======================================================================

[EXPERIMENT 1] Default partitioning

Data size: 100 elements
Number of partitions: 4
Default parallelism: 4

Partition 0: 25 elements - [1, 2, 3, 4, 5]...
Partition 1: 25 elements - [26, 27, 28, 29, 30]...
Partition 2: 25 elements - [51, 52, 53, 54, 55]...
Partition 3: 25 elements - [76, 77, 78, 79, 80]...

```
In the default partitioning, we can observe that the RDD is divided based on the number of CPU cores available. In our case, we have 4 cores, which explains why the data (100 elements) is distributed across 4 partitions by default.
for default partitionning we use :  rdd = sc.parallelize(data) in (script/lab2_partitions.py)

```
[EXPERIMENT 2] Custom number of partitions

2 partitions:  2 partitions
4 partitions:  4 partitions
10 partitions: 10 partitions

Distribution with 4 partitions:
  Partition 0: 25 elements - [1, 2, 3, 4, 5]...
  Partition 1: 25 elements - [26, 27, 28, 29, 30]...
  Partition 2: 25 elements - [51, 52, 53, 54, 55]...
  Partition 3: 25 elements - [76, 77, 78, 79, 80]...

```
In this second case, we explicitly set the number of partitions to 4 using: rdd_4 = sc.parallelize(data, numSlices=4)


```
[EXPERIMENT 3] Repartitioning existing RDD

Original partitions: 4
After repartition(8): 8
After coalesce(2): 2

```
In this experiment, we performed tests on an RDD initially partitioned into 4 partitions.

First case: We repartitioned it into 8 partitions using repartition(8), which involved a complete shuffle - meaning all data from the 4 original partitions was completely remixed and redistributed across 8 new partitions.

Second case: We used rdd_4.coalesce(2) for redistribution through merging without shuffle - meaning we simply merged the 4 original partitions into 2 partitions without any data reshuffling.


```
[EXPERIMENT 5] Performance impact of partitioning

25/11/27 11:52:28 INFO DAGScheduler: Job 2 finished: reduce at /opt/spark/script/lab2_partitions.py:98, took 1121.359486 ms
Partitions:  1 | Time: 1.1700s | Result: 1000001000000

25/11/27 11:52:29 INFO DAGScheduler: Job 3 finished: reduce at /opt/spark/script/lab2_partitions.py:98, took 1019.009996 ms
Partitions:  2 | Time: 1.0688s | Result: 1000001000000

25/11/27 11:52:30 INFO DAGScheduler: Job 4 finished: reduce at /opt/spark/script/lab2_partitions.py:98, took 853.775554 ms
Partitions:  4 | Time: 0.8997s | Result: 1000001000000

25/11/27 11:52:32 INFO DAGScheduler: Job 5 finished: reduce at /opt/spark/script/lab2_partitions.py:98, took 1895.553484 ms
Partitions:  8 | Time: 1.9382s | Result: 1000001000000

25/11/27 11:52:36 INFO DAGScheduler: Job 6 finished: reduce at /opt/spark/script/lab2_partitions.py:98, took 3296.775966 ms
Partitions: 16 | Time: 3.3411s | Result: 1000001000000
```
Here we observe that the processing time decreases from 1 partition up to 4 partitions, then increases. The optimal point is 4 partitions for this machine, as it took only 0.89 seconds.



## Questions to Answer: 
```
1. What is the default number of partitions on your machine?
Answer: 4 , generally it's depend on the number of CPU cores in the machine , every partition executed on one core

2. What happens to execution time as partitions increase from 1 to 16?
Answer: Execution time decreases until optimal point (4 partitions), then increases due to overhead.

3. What's the difference between repartition() and coalesce() ?
Answer:  repartition() does full shuffle and can increase/decrease partitions, while coalesce() only decreases partitions without shuffle

4. When would you use more partitions vs fewer partitions?
Answer: More partitions for large datasets and avoiding data skew, fewer partitions for optimal performance and reducing overhead.

```


## Output from lab2_map_operations.py

```
[OPERATION 1] map() - Parse CSV lines

First 3 parsed customers:
  James Garcia from Kyoto, Japan
  Patricia Smith from Toronto, Canada
  Michael Johnson from New York, USA
```


```
[OPERATION 2] map() - Extract names only

First 10 customer names:
  - James Garcia
  - Patricia Smith
  - Michael Johnson
  - John Miller
  - Michael Jones
  - John Williams
  - William Jones
  - Michael Johnson
  - Patricia Garcia
  - Mary Williams

```
in this case the map() function applies a lambda function to extract only the name of each customer.  (file : script/lab2_map_operations.py)

````
[OPERATION 3] map() - Create full name and email

First 5 customer profiles:
 James Garcia <james.garcia@company.com> [Regular]
  Patricia Smith <patricia.smith@company.com> [Regular]
  Michael Johnson <michael.johnson@company.com> [Enterprise]
  John Miller <john.miller@company.com> [Premium]
  Michael Jones <michael.jones@company.com> [Enterprise]
````
The map() function applies a function to transform and enrich each customer with new data.


````
[OPERATION 4] map() - Categorize credit limits

Customer tiers (first 10):
  James Garcia                   | Regular    | $   79397 | Platinum
  Patricia Smith                 | Regular    | $   80078 | Platinum
  Michael Johnson                | Enterprise | $   25538 | Silver
  John Miller                    | Premium    | $   10232 | Bronze
  Michael Jones                  | Enterprise | $   96836 | Platinum
  John Williams                  | Premium    | $   62785 | Gold
  William Jones                  | Premium    | $   82932 | Platinum
  Michael Johnson                | Enterprise | $   27361 | Silver
  Patricia Garcia                | Regular    | $   44010 | Silver
  Mary Williams                  | Regular    | $   57768 | Gold

````
The map() function here applies the categorize_customer function to classify each customer based on their credit limit and restructure the data.

````
[OPERATION 5] map() vs mapPartitions() performance

25/11/27 13:16:49 INFO DAGScheduler: Job 6 finished: reduce at /opt/spark/script/lab2_map_operations.py:107, took 372.602912 ms
map(): 0.4100s | Result: $59,524,239.50

25/11/27 13:16:49 INFO DAGScheduler: Job 7 finished: reduce at /opt/spark/script/lab2_map_operations.py:119, took 351.44165 ms
mapPartitions(): 0.3915s | Result: $59,524,239.50

````
1. What does the map() transformation return?
Answer: A new RDD with the same number of elements, each transformed by the applied function.

2. When should you use mapPartitions() instead of map()?
Answer: When you need to perform expensive setup operations (like database connections) once per partition rather than once per element.

3. Can map() change the number of elements in the RDD?
Answer: No, map() always returns the same number of elements. Use flatMap() to change the element count.