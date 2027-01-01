#!/bin/bash -i

# disable bash leniency, and log all errors to stderr!
set -ex

DF_LOG_FILE="/l/logs.nightly/df_nightly_monitor.log"

# Start the background process
(
    set +x  # Disable trace mode in this subshell
    while true; do
      echo >> "$DF_LOG_FILE"
      date -Iseconds >> "$DF_LOG_FILE"
      df --output / | tail -n +2 >> "$DF_LOG_FILE"
      echo "---" >> "$DF_LOG_FILE"
      sleep 1
    done
) &

DF_BG_PID=$!
echo "Started background df monitor with PID: $DF_BG_PID"

# do not leave it running if we fail
trap 'kill $DF_BG_PID 2>/dev/null || true' EXIT

# since we check in each nightly all.log we can start anew each night:
echo -n > /l/logs.nightly/all.log
echo "start: disk usage on /l:" > /l/logs.nightly/all.log
df -h /l >> /l/logs.nightly/all.log

# Oracle java 1.6.0_26
#export PATH=/usr/local/src/jdk1.6.0_26/bin:/usr/lib64/qt-3.3/bin:/usr/kerberos/sbin:/usr/kerberos/bin:/usr/lib64/ccache:/usr/local/bin:/bin:/usr/bin
#export JAVA_HOME=/usr/local/src/jdk1.6.0_26

# Oracle java 11
# export ANT_HOME=/usr/local/src/apache-ant-1.9.5
# export JAVA_HOME=/opt/jdk-11.0.2/
# export GRADLE_HOME=/usr/local/src/gradle-2.9
# export PATH=/l/rally:$ANT_HOME/bin:$JAVA_HOME/bin:$GRADLE_HOME/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games

# OpenJDK java 13
# export ANT_HOME=/usr/local/src/apache-ant-1.9.5
# export JAVA_HOME=/opt/jdk-13.0.1/
# export GRADLE_HOME=/usr/local/src/gradle-2.9
# export PATH=/l/rally:$ANT_HOME/bin:$JAVA_HOME/bin:$GRADLE_HOME/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games

# OpenJDK java 12
# export ANT_HOME=/usr/local/src/apache-ant-1.9.5
# export JAVA_HOME=/opt/jdk-12.0.2
# export GRADLE_HOME=/usr/local/src/gradle-2.9
# export PATH=/l/rally:$ANT_HOME/bin:$JAVA_HOME/bin:$GRADLE_HOME/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games

# OpenJDK java 15
#export ANT_HOME=/usr/local/src/apache-ant-1.9.5
#export JAVA_HOME=/opt/jdk-15.0.1/
#export GRADLE_HOME=/usr/local/src/gradle-2.9
#export PATH=$ANT_HOME/bin:$JAVA_HOME/bin:$GRADLE_HOME/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games

# OpenJDK java 17 -- MUST STAY HERE for gradle grrr!!!
#export ANT_HOME=/usr/local/src/apache-ant-1.9.5
#export JAVA_HOME=/opt/jdk-17.0.1/
#export GRADLE_HOME=/usr/local/src/gradle-2.9
#export PATH=$ANT_HOME/bin:$JAVA_HOME/bin:$GRADLE_HOME/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games

# Arch linux OpenJDK 19 build
#export ANT_HOME=/usr/local/src/apache-ant-1.9.5
#export JAVA_HOME=/usr/lib/jvm/java-19-openjdk
#export GRADLE_HOME=/usr/local/src/gradle-2.9
#export PATH=$ANT_HOME/bin:$JAVA_HOME/bin:$GRADLE_HOME/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games

#export ANT_HOME=/usr/local/src/apache-ant-1.9.5
#export JAVA_HOME=/usr/lib/jvm/java-22-openjdk
#export GRADLE_HOME=/usr/local/src/gradle-2.9
#export PATH=$ANT_HOME/bin:$JAVA_HOME/bin:$GRADLE_HOME/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games

#export ANT_HOME=/usr/local/src/apache-ant-1.9.5
#export JAVA_HOME=/usr/lib/jvm/jdk-23.0.2
#export GRADLE_HOME=/usr/local/src/gradle-2.9
#export PATH=$ANT_HOME/bin:$JAVA_HOME/bin:$GRADLE_HOME/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games

#export ANT_HOME=/usr/local/src/apache-ant-1.9.5
#export JAVA_HOME=/usr/lib/jvm/java-24-openjdk
#export GRADLE_HOME=/usr/local/src/gradle-2.9
#export PATH=$ANT_HOME/bin:$JAVA_HOME/bin:$GRADLE_HOME/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games

export ANT_HOME=/usr/local/src/apache-ant-1.9.5
export JAVA_HOME=/usr/lib/jvm/java-26-openjdk
export GRADLE_HOME=/usr/local/src/gradle-2.9
export PATH=$ANT_HOME/bin:$JAVA_HOME/bin:$GRADLE_HOME/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin:/usr/games

echo -e "\n\n$(date): now start nightly benchmarks"

# these kill my monitor!!
#pkill python3 || true
#pkill python || true
pkill java || true
pkill mencoder || true

# Gets this clone onto the latest main.  Local edits used to make git pull (and the whole night) fail, so first we set them
# aside: "git stash list" shows them and "git stash pop" brings them back.  Network errors get two more tries.
function update_clone() {
  local clone_dir=$1
  cd "$clone_dir"
  if ! git diff --quiet HEAD; then
    echo "WARNING: $clone_dir has local edits; now git stash them:"
    git diff --stat HEAD
    git stash push -m "set aside by nightly benchmarks $(date -Iseconds)"
  fi
  git checkout main
  local attempt
  for attempt in 1 2 3; do
    if git pull --ff-only origin main; then
      return 0
    fi
    echo "WARNING: git pull failed in $clone_dir (attempt $attempt of 3)"
    sleep 60
  done
  return 1
}

#echo "now git pull and build Lucene JARs..."
#echo "NOTE: not git pulling!! -- fix me once we debug #14630"
update_clone /l/trunk.nightly
cd /l/trunk.nightly/lucene
../gradlew clean
../gradlew jar >> gradlew.jar.geo.log 2>&1

update_clone /l/util.nightly
cd /l/util.nightly

echo "activate luceneutil venv"
make env
source .venv/bin/activate

# Force clean compile
rm -rf build || true
mkdir build

# leftover geo indices
rm -rf /b/osm?.*.small

# Runs all benchmarks.  One that fails does not stop the others:
STAGES_EXIT_CODE=0
python3 -u /l/util.nightly/src/python/runNightlyStages.py >> /l/logs.nightly/all.log 2>&1 || STAGES_EXIT_CODE=$?

echo
echo "Now rsync"
date
rsync --delete -lrtSO /l/logs.nightly/ /x/tmp/beast3.logs/logs.nightly/
rsync --delete -lrtSO /l/reports.nightly/ /x/tmp/beast3.logs/reports.nightly/

if [ $STAGES_EXIT_CODE -eq 0 ]; then
  echo "Touch nightly marker file..."
  date
  touch /x/tmp/beast3.nightly.bench
else
  echo "Some benchmarks failed: do NOT touch nightly marker file"
fi

echo "Backup bench logs to /ssd/logs.nightly.bak"
rsync -a /l/logs.nightly/ /ssd/logs.nightly.bak/

echo "end: disk usage on /l:" >> /l/logs.nightly/all.log
df -h /l >> /l/logs.nightly/all.log


# Reclaim (terminate) the background process
echo "Stopping background df process..."
kill $DF_BG_PID 2>/dev/null || true
# this returns the exit code of the process we just killed
wait $DF_BG_PID 2>/dev/null || true

echo "Background process stopped. Log file: $DF_LOG_FILE"
echo "Sample output:"
tail -3 "$DF_LOG_FILE"

exit $STAGES_EXIT_CODE
