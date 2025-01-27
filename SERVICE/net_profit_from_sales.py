from DATABASE.postgresql.repositories.net_profit_from_sales import NetProfitFromSalesTable


class NetProfitFromSalesService:
    async def get_net_profit_from_sales_data_by_db_latest_days(self, db, days=30):
        net_profit_from_sales = NetProfitFromSalesTable(db=db)
        db_result = await net_profit_from_sales.get_latest_30_days(days=days)

        from_table_result = {}
        for res in db_result:
            date_ymd = res['date'].strftime(format="%d-%m-%Y")
            date_md = res['date'].strftime("%d.%m")
            if res["article_id"] not in from_table_result:
                from_table_result[res["article_id"]] = {}
            from_table_result[res["article_id"]][date_ymd] = int(res['sum_by_sales'])
            from_table_result[res["article_id"]][date_md] = int(res['result_net_profit'])
        return from_table_result

    async def add_net_profit_sales_data_in_db(self, data, db):
        nps_table = NetProfitFromSalesTable(db=db)
        await nps_table.add_data(data)
