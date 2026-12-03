// scalafmt: { maxColumn = 120, style = defaultWithAlign }

addSbtPlugin("ch.epfl.scala"                   % "sbt-scalafix"     % "0.14.10")
addSbtPlugin("com.eed3si9n"                    % "sbt-buildinfo"    % "0.14.0")
addSbtPlugin("com.github.sbt"                  % "sbt-ci-release"   % "1.12.1")
addSbtPlugin("com.github.sbt"                  % "sbt-dynver"       % "5.2.0")
addSbtPlugin("com.github.sbt"                  % "sbt-ghpages"      % "0.10.0")
addSbtPlugin("com.github.sbt"                  % "sbt-git"          % "2.2.0")
addSbtPlugin("com.github.sbt"                  % "sbt-site-paradox" % "1.8.0")
addSbtPlugin("com.github.sbt"                  % "sbt-unidoc"       % "0.6.1")
addSbtPlugin("com.thesamet"                    % "sbt-protoc"       % "1.0.8")
addSbtPlugin("dev.cheleb"                      % "sbt-plantuml"     % "0.4.3")
addSbtPlugin("org.scalameta"                   % "sbt-scalafmt"     % "2.6.2")
addSbtPlugin("org.scoverage"                   % "sbt-scoverage"    % "2.4.4")
addSbtPlugin("org.scalameta"                   % "sbt-mdoc"         % "2.10.0")
addSbtPlugin("org.wartremover"                 % "sbt-wartremover"  % "3.6.3")
libraryDependencies += "com.thesamet.scalapb" %% "compilerplugin"   % "0.11.21"
