1
MATCH (u:User) RETURN u ORDER BY rand() LIMIT 5;
 
2
MATCH (a:User)-[:FOLLOWS]->(b:User)
RETURN a.username AS follower, b.username AS followed
ORDER BY rand() LIMIT 5;
 
3
MATCH (t:Tweet) WHERE t.text IS NOT NULL
RETURN t.text ORDER BY rand() LIMIT 3;

4
MATCH p=(rt:Tweet)-[:RETWEETS]->(orig:Tweet)
RETURN p LIMIT 20;
 
5
To keep imports idempotent and avoid duplicates (works with the uniqueness constraints you set).
6
MATCH (t:Tweet)
WITH count(t) AS total,
     sum(CASE WHEN t.createdAt IS NULL THEN 1 ELSE 0 END) AS missing
RETURN missing, total, toFloat(missing)/total AS missing_ratio;

7
MATCH ()-[r]->()
RETURN type(r) AS rel_type, count(*) AS n
ORDER BY n DESC;
 

8
MATCH (rt:Tweet)-[:RETWEETS]->(orig:Tweet)
RETURN rt.text AS retweet_text, orig.text AS original_text
LIMIT 10;
 
9
MATCH (t:Tweet) WHERE t.createdAt IS NOT NULL
RETURN date(t.createdAt).year AS year, count(*) AS tweets
ORDER BY year;
 
10
MATCH (t:Tweet)
WHERE t.createdAt >= datetime('2021-01-01T00:00:00')
  AND t.createdAt <  datetime('2022-01-01T00:00:00')
RETURN t;
 
11
MATCH (t:Tweet) WHERE t.createdAt IS NOT NULL
RETURN date(t.createdAt) AS day, count(*) AS tweets
ORDER BY tweets DESC
LIMIT 4;

 
12
MATCH (u:User)<-[:MENTIONS]-(:Tweet)
WHERE NOT (u)-[:PUBLISH]->(:Tweet)
RETURN count(DISTINCT u) AS users_mentioned_without_publication;
 
13
MATCH (u:User)-[:PUBLISH]->(orig:Tweet)<-[:RETWEETS]-(rt:Tweet)
RETURN u.username AS author, count(DISTINCT rt) AS distinct_retweets
ORDER BY distinct_retweets DESC
LIMIT 5;
 
14
MATCH (u:User)<-[:MENTIONS]-(:Tweet)
RETURN u.username AS user, count(*) AS mentions
ORDER BY mentions DESC
LIMIT 5;

 
15
MATCH (u:User)<-[:FOLLOWS]-(:User)
RETURN u.username AS user, count(*) AS followers
ORDER BY followers DESC
LIMIT 10;
 
16
MATCH (u:User)-[:FOLLOWS]->(:User)
RETURN u.username AS user, count(*) AS following
ORDER BY following DESC
LIMIT 10;
 







