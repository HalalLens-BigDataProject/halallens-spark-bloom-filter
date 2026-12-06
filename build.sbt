
ThisBuild / version := "0.1.0-SNAPSHOT"

ThisBuild / scalaVersion := "2.13.18"

ThisBuild / organization := "org.halallens"

val sparkVersion = "3.4.4"

lazy val root = (project in file("."))
  .settings(

    name := "halallens-spark-bloom-filter",

    libraryDependencies ++= Seq(

      "org.apache.spark" %% "spark-core" % sparkVersion,

      "org.apache.spark" %% "spark-sql" % sparkVersion,

      "org.apache.spark" %% "spark-sql-kafka-0-10" % sparkVersion,

      "com.typesafe" % "config" % "1.4.3",

      "org.scalatest" %% "scalatest" % "3.2.19" % Test

    ),

    Compile / run / fork := true,

    Test / fork := true,

    Test / parallelExecution := false,

    javaOptions ++= Seq(
      "-Xms512m",
      "-Xmx2g",
      "-Dfile.encoding=UTF-8",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.net=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
      "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
      "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
    ),

    scalacOptions ++= Seq(
      "-deprecation",
      "-feature",
      "-unchecked"
    )

  )
