# This Dockerfile defines an image that runs the Lucille Admin API using the latest OpenJDK 21
# with a Lucille configuration file that can be specified via an environment variable.
#
# To build an image using this Dockerfile you must first:
#   clone the lucille repo
#   run "mvn clean install -Pshaded-plugin-jars -Padmin-ui" from the top-level lucille repo (builds target/lucille-api-plugin.jar and lucille-admin-ui/target/lucille-admin-ui.jar; -Padmin-ui needs network access for Node)
#
# Once you have completed the build process locally, you should cd into the top level of the lucille-api module
# and run the following command to build the image:
#
#   docker build -t lucille-api .
#
# Now that you have built the image, you can launch a container running that image.
# The Admin API will start when the image launches.
# You need to tell Lucille which configuration file it should use.
# You can use a config file inside the image (this Dockerfile copies conf/* into the image)
# You can also use a config file on your local filesystem.
#
# conf/api.yml enables authentication and reads the password from LUCILLE_API_PASSWORD, so set it when you launch.
# To launch the container with the example config file that's inside the image, run this:
#   docker run --env DROPWIZARD_CONF=conf/api.yml --env LUCILLE_API_PASSWORD=<password> -p 8080:8080 lucille-api
# In the above command, "conf/api.yml" is a path inside the image
#
# To use a config file on your local filesystem, assuming that the file lives at <absolute-path-on-local-fs>/conf/my_file.conf
# run this:
#
#   docker run --env DROPWIZARD_CONF=/mnt/conf/api_conf.yml --env LUCILLE_API_PASSWORD=<password> -v <absolute-path-on-local-fs>/conf:/mnt/conf -p 8080:8080 lucille-api
#
# The API logs through log4j2 with Lucille's default logging config, the same as the lucille image. The image ships an
# editable copy at /lucille-api/conf/log4j2.xml; set LUCILLE_LOG4J_CONF to use a different file (for example one you mount).
# By default, log output is written both to STDOUT and to files in /lucille-api/log.
# Since log output goes to STDOUT you will see it in the container's output.
# If you want to view it after the container terminates you can run "docker ps -a" to find the ID of the terminated container.
# Once you have the ID, you can then run "docker logs <ID>" to see the output.
# If you would like the container to write logs to your local filesystem, you can add a parameter like the following one
# when you launch the container. Output written to "/lucille-api/log" inside the container will then go to your chosen
# local directory which is specified here as <absolute-path-on-local-fs>/mylog. The "mylog" directory will be created if
# it does not already exist:
#
#       -v <absolute-path-on-local-fs>/mylog:/lucille-api/log
#
# What follows is the main content of this Dockerfile:
#
# we use a base image with the latest OpenJDK 21
FROM eclipse-temurin:21-jre

LABEL maintainer="kmwtechnology"
LABEL description="Lucille API base image"

WORKDIR /lucille-api

# remove pebble due to CVE with go. unused. Clear the apt lists in the same layer or they ship in the image.
RUN apt-get update && apt-get upgrade -y && rm -rf /var/lib/apt/lists/* && rm -f /usr/bin/pebble /bin/pebble

# non-root user. Created before the COPYs so they can set ownership with --chown: a "chown -R" after them
# would store a second copy of every file (including the jar) in its own layer.
RUN groupadd -r lucille \
 && useradd -r -g lucille -d /lucille-api -s /usr/sbin/nologin lucille \
 && chown lucille:lucille /lucille-api

# we copy local build artifacts and configuration into the image that we're building
COPY --chown=lucille:lucille conf/ /lucille-api/conf/
COPY --chown=lucille:lucille target/lucille-api-plugin.jar /lucille-api/lib/lucille-api-plugin.jar
COPY --chown=lucille:lucille lucille-admin-ui/target/lucille-admin-ui.jar /lucille-api/lib/lucille-admin-ui.jar
# Editable default logging config: lucille-logging's lucille-log4j2.xml, copied to target/conf by the Maven build
COPY --chown=lucille:lucille target/conf/lucille-log4j2.xml /lucille-api/conf/log4j2.xml

# Set the necessary environment variables
ENV JAVA_OPTS=""
ENV DROPWIZARD_CONF="conf/api.yml"
ENV LUCILLE_LOG4J_CONF="/lucille-api/conf/log4j2.xml"

# Expose port 8080 so we can make requests to the API
EXPOSE 8080

COPY docker-entrypoint.sh /lucille-api/docker-entrypoint.sh
RUN chmod +x /lucille-api/docker-entrypoint.sh

USER lucille

ENTRYPOINT ["/lucille-api/docker-entrypoint.sh"]