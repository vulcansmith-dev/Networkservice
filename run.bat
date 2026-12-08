@echo off
REM Network Service Failover - build, test ^& run helper (Windows)
REM
REM Usage:
REM   run.bat compile    compile sources into classes\
REM   run.bat test       compile sources + tests, run automated suite
REM   run.bat primary    start primary server   (terminal 1)
REM   run.bat backup     start backup server    (terminal 2)
REM   run.bat client     start client           (terminal 3)
REM   run.bat all        compile, then print the three run commands
REM
REM Optional: copy failover.properties.example to failover.properties to
REM configure endpoints, timeouts, retries and failback.
REM
REM To simulate primary failure: type "stop" + Enter in the primary
REM terminal, or close that terminal window / press Ctrl+C.

setlocal
cd /d "%~dp0"

if "%~1"=="" set CMD=all
if not "%~1"=="" set CMD=%~1

if /i "%CMD%"=="compile" goto :compile
if /i "%CMD%"=="test"    goto :test
if /i "%CMD%"=="primary" goto :primary
if /i "%CMD%"=="backup"  goto :backup
if /i "%CMD%"=="client"  goto :client
if /i "%CMD%"=="all"     goto :all
echo Unknown command: %CMD%
echo Usage: run.bat [compile^|test^|primary^|backup^|client^|all]
exit /b 1

:compile
if not exist classes mkdir classes
javac -d classes src\*.java
if errorlevel 1 exit /b 1
echo Compiled -^> classes\
goto :eof

:test
call :compile || exit /b 1
if not exist classes mkdir classes
javac -cp classes -d classes test\*.java
if errorlevel 1 exit /b 1
java -Dfailover.quiet=true -cp classes TestRunner
goto :eof

:primary
call :compile || exit /b 1
java -cp classes PrimaryServer
goto :eof

:backup
call :compile || exit /b 1
java -cp classes BackupServer
goto :eof

:client
call :compile || exit /b 1
java -cp classes Client
goto :eof

:all
call :compile || exit /b 1
echo Open three terminals and run:
echo.
echo   Terminal 1:  run.bat primary
echo   Terminal 2:  run.bat backup
echo   Terminal 3:  run.bat client
echo.
echo Then, to test failover, type "stop" in Terminal 1 (or Ctrl+C there).
echo Run run.bat test to execute the automated test suite.
