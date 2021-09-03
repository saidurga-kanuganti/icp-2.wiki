!apt-get install openjdk-8-jdk-headless -qq > /dev/null
!wget -q https://downloads.apache.org/spark/spark-3.0.3/spark-3.0.3-bin-hadoop3.2.tgz
!tar xf spark-3.0.3-bin-hadoop3.2.tgz
!pip install -q findspark

!ls /usr/lib/jvm/

import os
os.environ["JAVA_HOME"] = "/usr/lib/jvm/java-8-openjdk-amd64"
os.environ["SPARK_HOME"] = "/content/spark-3.0.3-bin-hadoop3.2"

!pip install pyspark

from pyspark import SparkContext, SparkConf
conf = SparkConf().setAppName("Big_Data_Application_ICP_2").setMaster("local[*]")
script = SparkContext.getOrCreate(conf=conf)

from google.colab import files
files.upload()

data = script.textFile('icp2.txt')

data.count()

output:1

data.take(1)

output:['As the Labor Day holiday nears, many people are planning travel and get-togethers to see family and friends.Unfortunately, this is occurring at the same time Covid-19 rates are climbing. The rates of new coronavirus infections are higher than they have been since January. Hospitalizations are also at their highest levels since January. In many parts of the United States, both infections and hospitalizations are higher than they were during Labor Day weekend in 2020.How should people think about Covid-19 safety now, compared to last year? Is it safe to see family and friends? What if extended family members want to stay in a house together -- what are some steps they should take to reduce risk? And how does the start of school affect our risk?To help navigate these questions, we spoke with CNN Medical Analyst Dr.Leana Wen. Wen is an emergency physician and visiting professor of health policy and management at the George Washington University Milken Institute School of Public Health. She\'s also author of a new book, "Lifelines: A Doctor\'s Journey in the Fight for Public Health.Things are very different this Labor Day compared to last year for one main reason. We have vaccines that are safe and protect very well against severe Covid-19 disease. People who are unvaccinated are 29 times more likely to be hospitalized for severe Covid-19 than people who are vaccinated, Los Angeles County health officials said in a report published by the US Centers for Disease Control and Prevention.']

import string
def Func(sentence):
  sentence = sentence.translate(sentence.maketrans('','',string.punctuation))
  sentence = sentence.strip()
  return sentence

words = data.flatMap(lambda sentence: Func(sentence).split())

words.count()

output:245

words.take(10)

output:['As',
 'the',
 'Labor',
 'Day',
 'holiday',
 'nears',
 'many',
 'people',
 'are',
 'planning']

words_only = words.filter(lambda x: not x.isnumeric())

words_only.count()

output:244

capital_words = words_only.map(lambda x: x.capitalize())

cap_words = capital_words.map(lambda x: (x[0], x))

cap_words.count()

output:244

output:[('A', 'As'),
 ('T', 'The'),
 ('L', 'Labor'),
 ('D', 'Day'),
 ('H', 'Holiday'),
 ('N', 'Nears'),
 ('M', 'Many'),
 ('P', 'People'),
 ('A', 'Are'),
 ('P', 'Planning'),
 ('T', 'Travel'),
 ('A', 'And'),
 ('G', 'Gettogethers'),
 ('T', 'To'),
 ('S', 'See'),
 ('F', 'Family'),
 ('A', 'And'),
 ('F', 'Friendsunfortunately'),
 ('T', 'This'),
 ('I', 'Is'),
 ('O', 'Occurring'),
 ('A', 'At'),
 ('T', 'The'),
 ('S', 'Same'),
 ('T', 'Time')]

cap_words.take(25)

distinct_words = cap_words.distinct()

distinct_words.count()

output:150

distinct_words.take(25)

[('A', 'As'),
 ('D', 'Day'),
 ('N', 'Nears'),
 ('M', 'Many'),
 ('P', 'People'),
 ('A', 'Are'),
 ('P', 'Planning'),
 ('T', 'Travel'),
 ('G', 'Gettogethers'),
 ('T', 'To'),
 ('T', 'This'),
 ('I', 'Is'),
 ('S', 'Same'),
 ('T', 'Time'),
 ('R', 'Rates'),
 ('O', 'Of'),
 ('N', 'New'),
 ('H', 'Higher'),
 ('H', 'Have'),
 ('S', 'Since'),
 ('J', 'January'),
 ('H', 'Hospitalizations'),
 ('A', 'Also'),
 ('T', 'Their'),
 ('I', 'In')]

words_sorted = distinct_words.reduceByKey(lambda x,y:str(x)+ ',' + ' ' + str(y))

words_sorted.take(10)

output:[('N', 'Nears, New, Now, Navigate'),
 ('S',
  'Same, Since, States, Should, Stay, Steps, Start, Spoke, Shes, Severe, See, Safety, Safe, Some, School, Said'),
 ('R', 'Rates, Risk, Riskto, Report, Reduce, Reason'),
 ('O', 'Of, One, Occurring, Our, Officials'),
 ('J', 'January, Journey'),
 ('W', 'Weekend, What, Want, Wen, Washington, Were, We, With, Well, Who'),
 ('C',
  'Compared, County, Centers, Covid19, Climbing, Coronavirus, Cnn, Control'),
 ('L', 'Last, Labor, Levels, Lifelines, Likely, Los'),
 ('A',
  'As, Are, Also, A, An, Author, Against, And, At, About, Affect, Analyst, Angeles'),
 ('D', 'Day, Does, Doctors, During, Drleana, Different, Disease')]

words_sorted_byorder = words_sorted.sortByKey(False)

words_sorted_byorder.take(25)

output:[('Y', 'Year'),
 ('W', 'Weekend, What, Want, Wen, Washington, Were, We, With, Well, Who'),
 ('V', 'Vaccines, Vaccinated, Visiting, Very'),
 ('U', 'Us, United, University, Unvaccinated'),
 ('T',
  'Travel, To, This, Time, Their, Think, Take, Times, The, Than, They, Together, These, That'),
 ('S',
  'Same, Since, States, Should, Stay, Steps, Start, Spoke, Shes, Severe, See, Safety, Safe, Some, School, Said'),
 ('R', 'Rates, Risk, Riskto, Report, Reduce, Reason'),
 ('Q', 'Questions'),
 ('P',
  'People, Planning, Parts, Physician, Protect, Published, Professor, Policy, Public, Prevention'),
 ('O', 'Of, One, Occurring, Our, Officials'),
 ('N', 'Nears, New, Now, Navigate'),
 ('M', 'Many, Members, Management, More, Medical, Milken, Main'),
 ('L', 'Last, Labor, Levels, Lifelines, Likely, Los'),
 ('J', 'January, Journey'),
 ('I', 'Is, In, If, Infections, It, Institute'),
 ('H',
  'Higher, Have, Hospitalizations, How, Health, Hospitalized, Holiday, Highest, House, Help, Healththings'),
 ('G', 'Gettogethers, George'),
 ('F', 'Friends, Fight, For, Family, Friendsunfortunately'),
 ('E', 'Emergency, Extended'),
 ('D', 'Day, Does, Doctors, During, Drleana, Different, Disease'),
 ('C',
  'Compared, County, Centers, Covid19, Climbing, Coronavirus, Cnn, Control'),
 ('B', 'Both, Be, By, Been, Book'),
 ('A',
  'As, Are, Also, A, An, Author, Against, And, At, About, Affect, Analyst, Angeles'),
 ('2', '2020how')]