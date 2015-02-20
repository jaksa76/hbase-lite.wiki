```java
HLTable<Tweet> tweets = new HTable<Tweet>("tweets", family("cf", columns("id", "txt", "date", "usr")), new TweetConverter());

// in the future we will support JPA mapping
HLTable<Tweet> tweets = new HTable<Tweet>("tweets", family("cf", columns("id", "txt", "date", "usr")));

// you can retrieve your domain object by key, store it or iterate through all the objects in the table
Tweet t = tweets.get("123");
tweets.store(t);
Iterable<Tweet> tweets = tweets.all();

// you can pass a scan to filter objects
tweets.all(myFilter());

// you can run a reduce on a table and get the results immediately
// notice that all the inputs are sent to the same group
long tweets.reduce((Tweet t) -> {
    long n = 0;
    for (Tweet tweet : tweets) n++;
    return n;
  });

// you can modify all the records in a table
tweets.apply((Tweet t) -> t.addFavourite());

// you can split the reduce into multiple groups using a partition
// in Hadoop MR terms the partition determines the key of the mapper output
// notice that in this case reduce returns an iterable
Iterable<UserStats> stats = tweets.map((Tweet t) -> t.getUserInfo())
       .partitionBy((UserInfo u) -> info.username())
       .reduce((Itarable<UserInfo> infos) -> new UserStats(infos));

// the order of partition and map is irrelevant
tweets.partitionBy((Tweet t) -> t.getUserInfo().getUser())
      .map((Tweet t) -> t.getUserInfo())
      .reduce((Iterable<UserInfo> infos -> new UserStats(infos));

// you can omit the reduce and map things directly
// or you can map them to another table
HLTable posts = new HLTable("posts", family)
tweets.mapToTable(posts, (Tweet t) -> new Post(t));


// you can collect the results locally before you send them to reducers
tweets.partitionBy((Tweet t) -> t.getUserInfo().getUser())
      .collect((Iterable<Tweet> tweets) -> {
          int count = 0; for (Tweet t : tweets) count++;
          String user = tweets.next().getUserInfo().getUser();
          return new UserStat(user, count);
      }).reduce((Iterable<UserStat> stats) -> {
          String user = stats.next().getUser();
          int sum = 0; for (UserStat stat : stats) sum += stat.getCount();
          return new UserStat(first(stats).getUser(), sum(stats));
      });
      
// you can chain map functions
tweets.map((Tweet t) -> t.getUserInfo()).map((UserInfo info) -> info.getUser())
      .reduce((Iterable<String> user) -> new UserStat(first(user), count(user)));

// you can specify several levels of partitioning
tweets.partitionBy((Tweet t) -> t.getUserInfo().getUser())
      .partitionBy((Tweet t) -> t.getDate())
      .reduce((Iterable<Tweet> tweets) -> new UserDateStat(first(tweets).getUserInfo().getUser(), first(tweets).getDate(), count(tweets)));

// but there can be only one reduce and it will trigger the execution

// if you reduce to a table you can get the results
Iterable<UserStat> stats = tweets.partitionBy((Tweet t) -> t.getUserInfo().getUser())
      .reduceToTable(userStatsTable, (Iterable<Tweet> tweets) -> new UserStat(first(tweets).getUserInfo().getUser(), count(tweets)))
      .get();
      
// in the future a builder for scans will be added
TODO

```