name := "spark-payments"
version := "0.1.0"
scalaVersion := "2.12.18"

libraryDependencies +=
  "org.apache.spark" %% "spark-sql" % "3.5.10" % Provided

libraryDependencies +=
  "org.bouncycastle" % "bcprov-jdk18on" % "1.87" % Provided
