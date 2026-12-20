IF DB_ID('OrderServiceDemo') IS NULL CREATE DATABASE OrderServiceDemo;
GO
USE OrderServiceDemo;
GO
IF OBJECT_ID('dbo.Products','U') IS NULL
CREATE TABLE dbo.Products (product_id INT PRIMARY KEY, name VARCHAR(100) NOT NULL, stock INT NOT NULL CHECK(stock >= 0));
IF OBJECT_ID('dbo.Orders','U') IS NULL
CREATE TABLE dbo.Orders (order_id INT IDENTITY PRIMARY KEY, customer VARCHAR(100) NOT NULL, product_id INT NOT NULL REFERENCES dbo.Products(product_id), quantity INT NOT NULL CHECK(quantity > 0), status VARCHAR(20) NOT NULL DEFAULT 'PENDING' CHECK(status IN ('PENDING','CONFIRMED','CANCELLED')));
IF NOT EXISTS (SELECT 1 FROM dbo.Products WHERE product_id=1)
INSERT dbo.Products VALUES (1,'Keyboard',100);
GO
CREATE OR ALTER PROCEDURE dbo.usp_PlaceOrder
 @customer VARCHAR(100), @product_id INT, @quantity INT
AS
BEGIN
 SET NOCOUNT ON;
 SET XACT_ABORT ON;
 BEGIN TRY
  BEGIN TRANSACTION;
  IF @quantity IS NULL OR @quantity <= 0 THROW 50001, 'Invalid quantity', 1;
  UPDATE dbo.Products SET stock=stock-@quantity WHERE product_id=@product_id AND stock>=@quantity;
  IF @@ROWCOUNT=0 THROW 50002, 'Insufficient stock or unknown product', 1;
  INSERT dbo.Orders(customer,product_id,quantity,status) VALUES (@customer,@product_id,@quantity,'CONFIRMED');
  COMMIT TRANSACTION;
 END TRY
 BEGIN CATCH
  IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
  THROW;
 END CATCH
END;
GO
CREATE OR ALTER VIEW dbo.vw_order_summary AS
SELECT o.order_id,o.customer,p.name AS product,o.quantity,o.status
FROM dbo.Orders o JOIN dbo.Products p ON p.product_id=o.product_id;
GO
