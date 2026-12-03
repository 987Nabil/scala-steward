/*
 * Copyright 2018-2025 Scala Steward contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.scalasteward.core.coursier

import cats.Parallel
import cats.effect.Async
import cats.implicits.*
import coursier.cache.{CacheDefaults, FileCache}
import coursier.version.VersionConstraint
import coursier.{Dependency, Fetch, Module, ModuleName, Organization}
import java.net.URLClassLoader

/** An interface to fetch additional dependencies, i.e. custom URL handlers, via Coursier. */
trait CoursierDependenciesFetchAlg[F[_]] {
  def classLoader(dependencies: List[String]): F[ClassLoader]
}

object CoursierDependenciesFetchAlg {
  def create[F[_]](implicit parallel: Parallel[F], F: Async[F]): CoursierDependenciesFetchAlg[F] =
    (dependencies: List[String]) =>
      for {
        csrDependencies <- dependencies.traverse(parse[F])
        files <- Fetch[F](FileCache[F](CacheDefaults.location).withUserAgent(CoursierAlg.userAgent))
          .withDependencies(csrDependencies)
          .io
      } yield new URLClassLoader(files.map(_.toURI.toURL).toArray): ClassLoader

  private def parse[F[_]](dependency: String)(implicit F: Async[F]): F[Dependency] =
    dependency.split(':') match {
      case Array(org, name, version) =>
        F.pure(
          Dependency(Module(Organization(org), ModuleName(name)), VersionConstraint(version))
        )
      case _ =>
        F.raiseError(
          new IllegalArgumentException(
            s"Invalid coursier dependency '$dependency', expected <groupId>:<artifactId>:<version>"
          )
        )
    }
}
