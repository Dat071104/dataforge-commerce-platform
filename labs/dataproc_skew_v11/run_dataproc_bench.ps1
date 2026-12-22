<#
.SYNOPSIS
Safe operator wrapper for the DataForge v1.1 ephemeral GCP Dataproc Spark
skew benchmark.

.DESCRIPTION
Defaults to -DryRun: prints the exact plan/check/apply/submit/download/destroy
sequence without invoking terraform, gcloud or any cloud call.

With -Execute (and without -DryRun):
  1. terraform init + plan (saved plan file, private tfvars via -ProjectId)
  2. terraform show -json -> scripts/v11_check_dataproc_plan.py (fail-closed)
  3. explicit operator confirmation token
  4. terraform apply
  5. upload PySpark modules to the isolated staging bucket
  6. gcloud dataproc jobs submit pyspark (runs benchmark_skew.py)
  7. download JSON receipt(s) and render final Markdown (fail-closed)
  8. terraform destroy in a finally block
  9. verify cluster and bucket are absent via gcloud describe failures
#>
[CmdletBinding()]
param(
    [string]$ProjectId = "",
    [string]$TerraformExe = "terraform",
    [string]$PythonExe = "python",
    [string]$GcloudExe = "gcloud",
    [string]$TerraformVarsFile = "",
    [int]$Rows = 20000000,
    [int]$Iterations = 3,
    [int]$Warmups = 1,
    [int]$WorkerCount = 2,
    [int]$SpotWorkerCount = 0,
    [string]$WorkerMachineType = "n2-standard-4",
    [string]$OutputDir = "",
    [switch]$Execute,
    [switch]$DryRun
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$ExplicitParams = @($PSBoundParameters.Keys)

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$TfDir = Join-Path $RepoRoot "cloud\terraform\dataproc_bench"
$Checker = Join-Path $RepoRoot "scripts\v11_check_dataproc_plan.py"
$Renderer = Join-Path $PSScriptRoot "report_renderer.py"
$PlanFile = Join-Path $TfDir "v11_dataproc_bench.tfplan"
$PlanJson = Join-Path $TfDir "v11_dataproc_bench.tfplan.json"
$ReceiptName = "v11_dataproc_skew_receipt.json"
if ([string]::IsNullOrWhiteSpace($OutputDir)) {
    $OutputDir = Join-Path ([System.IO.Path]::GetTempPath()) "dataforge-v11-dataproc-receipts"
}

function Write-Step {
    param([string]$Message)
    Write-Host "[v11-dataproc] $Message"
}

function Invoke-Native {
    param(
        [string]$Exe,
        [string[]]$ArgumentList,
        [string]$Label
    )
    Write-Host ("  > {0} {1}" -f $Exe, ($ArgumentList -join " "))
    & $Exe @ArgumentList
    if ($LASTEXITCODE -ne 0) {
        throw "$Label failed with exit code $LASTEXITCODE"
    }
}

function Assert-CommandAvailable {
    param([string]$Name, [string]$FriendlyName)
    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "$FriendlyName executable '$Name' was not found on PATH."
    }
}

function Assert-RunParameters {
    if ($Rows -lt 1 -or $Rows -gt 50000000) {
        throw "Rows must be between 1 and 50,000,000."
    }
    if ($Iterations -lt 1 -or $Iterations -gt 10) {
        throw "Iterations must be between 1 and 10."
    }
    if ($Warmups -lt 0 -or $Warmups -gt 3) {
        throw "Warmups must be between 0 and 3."
    }
    if ($WorkerCount -lt 0 -or $WorkerCount -gt 4) {
        throw "WorkerCount must be between 0 and 4."
    }
    if ($SpotWorkerCount -lt 0 -or $SpotWorkerCount -gt 4) {
        throw "SpotWorkerCount must be between 0 and 4."
    }
    if (($WorkerCount + $SpotWorkerCount) -lt 1 -or ($WorkerCount + $SpotWorkerCount) -gt 6) {
        throw "WorkerCount + SpotWorkerCount must be between 1 and the hard cap of 6."
    }
    if (@("n2-standard-4", "e2-standard-4") -notcontains $WorkerMachineType) {
        throw "WorkerMachineType must be n2-standard-4 or e2-standard-4."
    }
    if ($ProjectId -and $ProjectId -notmatch "^[a-z][a-z0-9-]{4,28}[a-z0-9]$") {
        throw "ProjectId must be a valid lowercase GCP project ID."
    }
    if ($ProjectId -eq "your-gcp-project-id") {
        throw "Refusing to use the placeholder project ID 'your-gcp-project-id'."
    }
}

function Build-TerraformVarArgs {
    param([bool]$AllowMissingVarsFile = $false)
    $varArgs = @()
    $hasVarsFile = -not [string]::IsNullOrWhiteSpace($TerraformVarsFile)
    if ($hasVarsFile) {
        if (Test-Path -LiteralPath $TerraformVarsFile) {
            $resolvedVars = (Resolve-Path -LiteralPath $TerraformVarsFile).Path
        } elseif ($AllowMissingVarsFile) {
            $resolvedVars = $TerraformVarsFile
        } else {
            throw "TerraformVarsFile not found: $TerraformVarsFile"
        }
        $varArgs += "-var-file=$resolvedVars"
    }
    $overrides = @()
    if (-not $hasVarsFile) {
        # No var file: always pass all four Terraform inputs (defaults included).
        $overrides += "project_id=$ProjectId"
        $overrides += "worker_count=$WorkerCount"
        $overrides += "spot_worker_count=$SpotWorkerCount"
        $overrides += "worker_machine_type=$WorkerMachineType"
    } else {
        # With -var-file: explicit CLI parameters are appended after -var-file as
        # -var overrides, so CLI values take precedence and plan/apply/destroy all
        # receive the exact same variable set.
        if ($ExplicitParams -contains "ProjectId") { $overrides += "project_id=$ProjectId" }
        if ($ExplicitParams -contains "WorkerCount") { $overrides += "worker_count=$WorkerCount" }
        if ($ExplicitParams -contains "SpotWorkerCount") { $overrides += "spot_worker_count=$SpotWorkerCount" }
        if ($ExplicitParams -contains "WorkerMachineType") { $overrides += "worker_machine_type=$WorkerMachineType" }
    }
    foreach ($entry in $overrides) {
        $varArgs += "-var"
        $varArgs += $entry
    }
    return $varArgs
}

function Get-JsonProperty {
    param($Object, [string]$Name)
    if ($null -eq $Object) { return $null }
    $property = $Object.PSObject.Properties[$Name]
    if ($null -eq $property) { return $null }
    return $property.Value
}

function Resolve-PlanIdentity {
    param([string]$PlanJsonPath)
    $doc = Get-Content -LiteralPath $PlanJsonPath -Raw | ConvertFrom-Json
    $plannedValues = Get-JsonProperty $doc "planned_values"
    $outputs = Get-JsonProperty $plannedValues "outputs"
    $variables = Get-JsonProperty $doc "variables"
    $resolvedBucket = [string](Get-JsonProperty (Get-JsonProperty $outputs "staging_bucket") "value")
    $resolvedCluster = [string](Get-JsonProperty (Get-JsonProperty $outputs "cluster_name") "value")
    $resolvedRegion = [string](Get-JsonProperty (Get-JsonProperty $outputs "region") "value")
    if ([string]::IsNullOrWhiteSpace($resolvedRegion)) {
        $resolvedRegion = [string](Get-JsonProperty (Get-JsonProperty $variables "region") "value")
    }
    $resourceChanges = @(Get-JsonProperty $doc "resource_changes")
    foreach ($resourceChange in $resourceChanges) {
        if ($null -eq $resourceChange) { continue }
        $resourceType = [string](Get-JsonProperty $resourceChange "type")
        $after = Get-JsonProperty (Get-JsonProperty $resourceChange "change") "after"
        if ([string]::IsNullOrWhiteSpace($resolvedRegion) -and $resourceType -eq "google_dataproc_cluster") {
            $resolvedRegion = [string](Get-JsonProperty $after "region")
        }
        if ([string]::IsNullOrWhiteSpace($resolvedCluster) -and $resourceType -eq "google_dataproc_cluster") {
            $resolvedCluster = [string](Get-JsonProperty $after "name")
        }
        if ([string]::IsNullOrWhiteSpace($resolvedBucket) -and $resourceType -eq "google_storage_bucket") {
            $resolvedBucket = [string](Get-JsonProperty $after "name")
        }
    }
    $resolvedProject = [string](Get-JsonProperty (Get-JsonProperty $variables "project_id") "value")
    if ([string]::IsNullOrWhiteSpace($resolvedProject) -and $resolvedBucket.EndsWith("-df-v11-dataproc-bench")) {
        $resolvedProject = $resolvedBucket.Substring(0, $resolvedBucket.Length - "-df-v11-dataproc-bench".Length)
    }
    if ($resolvedProject -notmatch "^[a-z][a-z0-9-]{4,28}[a-z0-9]$") {
        throw "Unable to resolve a valid project_id from the Terraform plan JSON (got '$resolvedProject')."
    }
    if ($resolvedBucket -ne "$resolvedProject-df-v11-dataproc-bench") {
        throw "Planned staging_bucket '$resolvedBucket' does not match planned project '$resolvedProject'."
    }
    if ($resolvedCluster -notmatch "^dataforge-v11-[a-z0-9-]{1,30}$") {
        throw "Planned cluster_name '$resolvedCluster' is not a valid isolated v1.1 cluster name."
    }
    if ($resolvedRegion -ne "us-central1") {
        throw "Planned region '$resolvedRegion' must be us-central1."
    }
    return @{
        ProjectId   = $resolvedProject
        BucketName  = $resolvedBucket
        ClusterName = $resolvedCluster
        Region      = $resolvedRegion
    }
}

$isDryRun = $DryRun -or (-not $Execute)
Assert-RunParameters

if ($ProjectId) {
    $displayProject = $ProjectId
} elseif (-not [string]::IsNullOrWhiteSpace($TerraformVarsFile)) {
    $displayProject = "<from-tfvars-file>"
} else {
    $displayProject = "<approved-gcp-project-id>"
}
$bucketName = "$displayProject-df-v11-dataproc-bench"
$clusterName = "dataforge-v11-skew-bench"
$region = "us-central1"
$codePrefix = "gs://$bucketName/code"
$receiptUri = "gs://$bucketName/receipts/$ReceiptName"
$tfVarArgs = @(Build-TerraformVarArgs -AllowMissingVarsFile $isDryRun)
$varPreview = @($tfVarArgs)
if ([string]::IsNullOrWhiteSpace($ProjectId)) {
    $varPreview = @($varPreview | ForEach-Object {
        if ($_ -eq "project_id=") { "project_id=$displayProject" } else { $_ }
    })
}

if ($isDryRun) {
    Write-Host "[v11-dataproc] DRY RUN (default). No terraform/gcloud calls will be made."
    Write-Host "  Module directory : cloud/terraform/dataproc_bench"
    Write-Host "  Cluster          : $clusterName ($region, image 2.2-debian12)"
    Write-Host "  Bucket           : gs://$bucketName"
    Write-Host "  Workers          : primary=$WorkerCount spot=$SpotWorkerCount type=$WorkerMachineType"
    if (-not [string]::IsNullOrWhiteSpace($TerraformVarsFile)) {
        Write-Host "  Terraform vars   : -var-file=$TerraformVarsFile (explicit CLI -var overrides take precedence)"
    }
    Write-Host "  Dataset / iters  : rows=$Rows iterations=$Iterations warmups=$Warmups"
    Write-Host "  Output directory : $OutputDir"
    Write-Host ""
    Write-Host "  Planned steps (enabled by -Execute, never automatic):"
    Write-Host "   1. $TerraformExe -chdir=cloud/terraform/dataproc_bench init -input=false"
    Write-Host "   2. $TerraformExe -chdir=cloud/terraform/dataproc_bench plan -input=false $($varPreview -join ' ') -out=v11_dataproc_bench.tfplan"
    Write-Host "   3. export terraform show -json -> v11_dataproc_bench.tfplan.json (UTF-8)"
    Write-Host "   4. $PythonExe scripts/v11_check_dataproc_plan.py v11_dataproc_bench.tfplan.json (fail closed)"
    Write-Host "   5. explicit operator confirmation token"
    Write-Host "   6. $TerraformExe -chdir=cloud/terraform/dataproc_bench apply -input=false -auto-approve v11_dataproc_bench.tfplan"
    Write-Host "   7. $GcloudExe storage cp labs/dataproc_skew_v11/*.py $codePrefix/"
    Write-Host "   8. $GcloudExe dataproc jobs submit pyspark $codePrefix/benchmark_skew.py --project=$displayProject --region=$region --cluster=$clusterName --py-files=$codePrefix/metrics_collector.py,$codePrefix/finops_cost.py,$codePrefix/report_renderer.py -- --staging-root=gs://$bucketName --receipts-uri=$receiptUri --rows=$Rows --iterations=$Iterations --warmups=$Warmups --worker-count=$WorkerCount --spot-worker-count=$SpotWorkerCount --worker-machine-type=$WorkerMachineType"
    Write-Host "   9. $GcloudExe storage cp $receiptUri <output-dir>/$ReceiptName"
    Write-Host "  10. $PythonExe labs/dataproc_skew_v11/report_renderer.py --receipt <output-dir>/$ReceiptName --out <output-dir>/v11_dataproc_skew_report.md --final"
    Write-Host "  11. finally: $TerraformExe -chdir=cloud/terraform/dataproc_bench destroy -input=false -auto-approve $($varPreview -join ' ')"
    Write-Host "  12. verify absent: $GcloudExe dataproc clusters describe $clusterName --project=$displayProject --region=$region"
    Write-Host "       verify absent: $GcloudExe storage buckets describe gs://$bucketName --project=$displayProject"
    Write-Host ""
    Write-Host "  Re-run with -Execute and an approved -ProjectId to perform the live burst."
    exit 0
}

if ([string]::IsNullOrWhiteSpace($ProjectId) -and [string]::IsNullOrWhiteSpace($TerraformVarsFile)) {
    throw "-ProjectId (or -TerraformVarsFile providing project_id) is required with -Execute."
}
Assert-CommandAvailable -Name $TerraformExe -FriendlyName "Terraform"
Assert-CommandAvailable -Name $PythonExe -FriendlyName "Python"
Assert-CommandAvailable -Name $GcloudExe -FriendlyName "gcloud"
foreach ($requiredPath in @($TfDir, $Checker, $Renderer)) {
    if (-not (Test-Path $requiredPath)) {
        throw "Required path is missing: $requiredPath"
    }
}

$applied = $false
$stagingBucket = ""
$failure = $null
$cleanupFailure = $null

Write-Step "Live execution requested for project $ProjectId (cluster $clusterName, region $region)."
Write-Step "Cleaning stale local plan artifacts (no cloud calls)."
Remove-Item $PlanFile, $PlanJson -Force -ErrorAction SilentlyContinue

try {
    Write-Step "Step 1/8: terraform init"
    Invoke-Native -Exe $TerraformExe -ArgumentList @("-chdir=$TfDir", "init", "-input=false") -Label "terraform init"

    Write-Step "Step 2/8: terraform plan (saved plan, no apply)"
    $planArgs = @("-chdir=$TfDir", "plan", "-input=false") + $tfVarArgs + @("-out=$PlanFile")
    Invoke-Native -Exe $TerraformExe -ArgumentList $planArgs -Label "terraform plan"

    Write-Step "Exporting plan JSON via terraform show -json (UTF-8, no BOM)"
    $jsonLines = & $TerraformExe "-chdir=$TfDir" show -json $PlanFile
    if ($LASTEXITCODE -ne 0) {
        throw "terraform show -json failed with exit code $LASTEXITCODE"
    }
    $jsonText = (@($jsonLines) -join "`n") + "`n"
    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
    [System.IO.File]::WriteAllText($PlanJson, $jsonText, $utf8NoBom)

    Write-Step "Resolving planned project/bucket/cluster identity from plan JSON"
    $planIdentity = Resolve-PlanIdentity -PlanJsonPath $PlanJson
    $ProjectId = $planIdentity.ProjectId
    $stagingBucket = $planIdentity.BucketName
    $bucketName = $planIdentity.BucketName
    $clusterName = $planIdentity.ClusterName
    $region = $planIdentity.Region
    $codePrefix = "gs://$stagingBucket/code"
    $receiptUri = "gs://$stagingBucket/receipts/$ReceiptName"
    Write-Step "Resolved plan identity: project=$ProjectId bucket=$stagingBucket cluster=$clusterName region=$region"

    Write-Step "Step 3/8: fail-closed plan safety checker"
    Invoke-Native -Exe $PythonExe -ArgumentList @($Checker, $PlanJson) -Label "v11 plan safety checker"

    Write-Step "Showing saved plan summary for operator review"
    & $TerraformExe "-chdir=$TfDir" show -no-color $PlanFile
    if ($LASTEXITCODE -ne 0) {
        throw "terraform show failed with exit code $LASTEXITCODE"
    }

    Write-Step "Step 4/8: explicit confirmation required before billable apply"
    Write-Host "This will create ephemeral GCP Dataproc resources and incur cost (hard 2h auto-delete ceiling)."
    $confirmation = Read-Host "Type APPLY-DATAPROC-V11-BENCH to continue"
    if ($confirmation -ne "APPLY-DATAPROC-V11-BENCH") {
        throw "Confirmation token not provided; aborting before apply."
    }

    Write-Step "Step 5/8: terraform apply (saved plan)"
    $applied = $true
    Invoke-Native -Exe $TerraformExe -ArgumentList @("-chdir=$TfDir", "apply", "-input=false", "-auto-approve", $PlanFile) -Label "terraform apply"

    $outputBucket = ((& $TerraformExe "-chdir=$TfDir" output -raw staging_bucket) -join "").Trim()
    if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($outputBucket)) {
        throw "Unable to read staging_bucket output after apply."
    }
    $outputCluster = ((& $TerraformExe "-chdir=$TfDir" output -raw cluster_name) -join "").Trim()
    if ($LASTEXITCODE -ne 0 -or [string]::IsNullOrWhiteSpace($outputCluster)) {
        throw "Unable to read cluster_name output after apply."
    }
    if ($outputBucket -ne $stagingBucket -or $outputCluster -ne $clusterName) {
        $stagingBucket = $outputBucket
        $clusterName = $outputCluster
        throw "Applied outputs (bucket=$outputBucket, cluster=$outputCluster) disagree with the resolved plan identity."
    }
    $codePrefix = "gs://$stagingBucket/code"
    $receiptUri = "gs://$stagingBucket/receipts/$ReceiptName"

    Write-Step "Step 6/8: upload PySpark modules and submit Dataproc job"
    $jobFiles = @(
        "benchmark_skew.py",
        "metrics_collector.py",
        "finops_cost.py",
        "report_renderer.py"
    )
    foreach ($jobFile in $jobFiles) {
        $localJobFile = Join-Path $PSScriptRoot $jobFile
        Invoke-Native -Exe $GcloudExe -ArgumentList @("storage", "cp", $localJobFile, "$codePrefix/$jobFile") -Label "upload $jobFile"
    }
    $pyFiles = "$codePrefix/metrics_collector.py,$codePrefix/finops_cost.py,$codePrefix/report_renderer.py"
    $submitArgs = @(
        "dataproc", "jobs", "submit", "pyspark", "$codePrefix/benchmark_skew.py",
        "--project=$ProjectId",
        "--region=$region",
        "--cluster=$clusterName",
        "--py-files=$pyFiles",
        "--",
        "--staging-root=gs://$stagingBucket",
        "--receipts-uri=$receiptUri",
        "--rows=$Rows",
        "--iterations=$Iterations",
        "--warmups=$Warmups",
        "--worker-count=$WorkerCount",
        "--spot-worker-count=$SpotWorkerCount",
        "--worker-machine-type=$WorkerMachineType"
    )
    Invoke-Native -Exe $GcloudExe -ArgumentList $submitArgs -Label "Dataproc PySpark job"

    Write-Step "Step 7/8: download JSON receipt and render final Markdown (fail closed)"
    New-Item -ItemType Directory -Force -Path $OutputDir | Out-Null
    $localReceipt = Join-Path $OutputDir $ReceiptName
    $localReport = Join-Path $OutputDir "v11_dataproc_skew_report.md"
    Invoke-Native -Exe $GcloudExe -ArgumentList @("storage", "cp", $receiptUri, $localReceipt) -Label "download receipt"
    Invoke-Native -Exe $PythonExe -ArgumentList @($Renderer, "--receipt", $localReceipt, "--out", $localReport, "--final") -Label "final report renderer"
    Write-Step "Saved receipt: $localReceipt"
    Write-Step "Saved final report: $localReport"
}
catch {
    $failure = $_
    Write-Host "[v11-dataproc] ERROR: $($_.Exception.Message)"
}
finally {
    if ($applied) {
        Write-Step "Step 8/8: terraform destroy (always runs after apply)"
        try {
            $destroyArgs = @("-chdir=$TfDir", "destroy", "-input=false", "-auto-approve") + $tfVarArgs
            Invoke-Native -Exe $TerraformExe -ArgumentList $destroyArgs -Label "terraform destroy"

            if ([string]::IsNullOrWhiteSpace($stagingBucket)) {
                $stagingBucket = "$ProjectId-df-v11-dataproc-bench"
            }
            Write-Step "Verifying cluster and bucket absence"
            # Expected NOT_FOUND/404 stderr must not throw a terminating
            # NativeCommandError under $ErrorActionPreference = "Stop"; run
            # both describe calls with Continue, then restore in finally.
            $prevEap = $ErrorActionPreference
            $ErrorActionPreference = "Continue"
            try {
                $clusterOutput = & $GcloudExe dataproc clusters describe $clusterName --project=$ProjectId --region=$region 2>&1
                $clusterRc = $LASTEXITCODE
                $clusterText = ($clusterOutput | Out-String)
                if ($clusterRc -eq 0) {
                    $cleanupFailure = "Cluster $clusterName still exists after destroy."
                    Write-Host "[v11-dataproc] ERROR: $cleanupFailure"
                    Write-Host $clusterText
                } elseif ($clusterText -match "NOT_FOUND|404|does not exist") {
                    Write-Host "[v11-dataproc] Verified cluster absent: $clusterName"
                } else {
                    $cleanupFailure = "Cluster $clusterName absence could not be verified (gcloud exit $clusterRc, no NOT_FOUND/404 marker)."
                    Write-Host "[v11-dataproc] ERROR: $cleanupFailure"
                    Write-Host $clusterText
                }

                $bucketOutput = & $GcloudExe storage buckets describe "gs://$stagingBucket" --project=$ProjectId 2>&1
                $bucketRc = $LASTEXITCODE
                $bucketText = ($bucketOutput | Out-String)
                if ($bucketRc -eq 0) {
                    $cleanupFailure = "Bucket gs://$stagingBucket still exists after destroy."
                    Write-Host "[v11-dataproc] ERROR: $cleanupFailure"
                    Write-Host $bucketText
                } elseif ($bucketText -match "NOT_FOUND|404|does not exist") {
                    Write-Host "[v11-dataproc] Verified bucket absent: gs://$stagingBucket"
                } else {
                    $cleanupFailure = "Bucket gs://$stagingBucket absence could not be verified (gcloud exit $bucketRc, no NOT_FOUND/404 marker)."
                    Write-Host "[v11-dataproc] ERROR: $cleanupFailure"
                    Write-Host $bucketText
                }
            } finally {
                $ErrorActionPreference = $prevEap
            }
        }
        catch {
            $cleanupFailure = $_.Exception.Message
            Write-Host "[v11-dataproc] ERROR during destroy/verification: $cleanupFailure"
        }
    } else {
        Write-Step "Apply was not reached; destroy not required."
    }
    Remove-Item $PlanFile, $PlanJson -Force -ErrorAction SilentlyContinue
}

if ($failure -or $cleanupFailure) {
    exit 1
}
Write-Step "Benchmark wrapper completed. Verify receipt status COMPLETE and parity PASS before publishing any numbers."
exit 0
