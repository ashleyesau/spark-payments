case class Payment(
  transactionId: String,
  merchantId: String,
  amountMinor: Long,
  status: String
)

object PaymentExercise extends App {
  val payments = List(
    Payment("T001", "M001", 15000L, "completed"),
    Payment("T002", "M001", 25000L, "completed"),
    Payment("T003", "M002", 10000L, "declined"),
    Payment("T004", "M002", 35000L, "completed")
  )

  val completed = payments.filter(payment => payment.status == "completed")
  println(completed)

  val grouped = completed.groupBy(payment => payment.merchantId)
  println(grouped)

  val totals = grouped.map {
    case (merchantId, records) =>
      (merchantId, records.map(p => p.amountMinor).sum)
  }
  println(totals)
}
